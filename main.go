// Servidor de cosmeticos compartidos de Lelelay.
//
// Guarda lo que lleva puesto cada jugador y se lo entrega a los demas clientes.
// La identidad se verifica con Mojang: el launcher hace "join" en la sesion de Mojang con un texto aleatorio
// que da este servidor, y el servidor comprueba con "hasJoined" que ese jugador de verdad lo hizo.
package main

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	nonceTTL   = 2 * time.Minute
	tokenTTL   = 24 * time.Hour
	maxNonces  = 20000
	maxTokens  = 100000
	maxUUIDs   = 50
	maxValue   = 40
	maxProfile = 4096
)

// Mismas claves que CosmeticProfile.KEYS del cliente.
var allowedKeys = map[string]bool{
	"cape": true, "halo": true, "crown": true, "pet": true, "petSide": true, "aura": true,
	"auraColor": true, "vincha": true, "alas": true, "punos": true, "botas": true, "combo": true,
	"katana": true, "pc": true, "guadana": true, "lentes": true, "cola": true, "bufanda": true,
}

var (
	nameRe       = regexp.MustCompile(`^[A-Za-z0-9_]{1,16}$`)
	uuidRe       = regexp.MustCompile(`^[0-9a-f]{32}$`)
	errNotJoined = errors.New("jugador no verificado por Mojang")
)

type profile map[string]string

// ---------- almacenamiento en disco ----------

type store struct {
	mu   sync.Mutex
	path string
	data map[string]profile
}

func newStore(path string) (*store, error) {
	s := &store{path: path, data: map[string]profile{}}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(b, &s.data); err != nil {
			return nil, fmt.Errorf("%s esta danado: %w", path, err)
		}
		if s.data == nil {
			s.data = map[string]profile{}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return s, nil
}

func (s *store) put(uuid string, p profile) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, had := s.data[uuid]
	s.data[uuid] = p
	b, err := json.Marshal(s.data)
	if err == nil {
		tmp := s.path + ".tmp"
		if err = os.WriteFile(tmp, b, 0o600); err == nil {
			err = os.Rename(tmp, s.path)
		}
	}
	if err != nil { // no dejar en memoria algo que no quedo guardado
		if had {
			s.data[uuid] = old
		} else {
			delete(s.data, uuid)
		}
	}
	return err
}

func (s *store) get(uuid string) (profile, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.data[uuid]
	return p, ok
}

// ---------- servidor ----------

type tokenInfo struct {
	uuid string
	name string
	exp  time.Time
}

type server struct {
	st          *store
	mojang      string
	premiumFile string // opcional: lista de jugadores premium de Lelelay; vacio = cualquier cuenta de Minecraft original
	hc          *http.Client
	now         func() time.Time

	mu     sync.Mutex
	nonces map[string]time.Time
	tokens map[string]tokenInfo

	chat chatState

	emoMu  sync.Mutex
	emotes map[string]emoteInfo

	voice *voiceHub

	cardMu sync.Mutex
}

func newServer(st *store, mojangURL string) *server {
	return &server{
		st:     st,
		mojang: strings.TrimRight(mojangURL, "/"),
		hc:     &http.Client{Timeout: 8 * time.Second},
		now:    time.Now,
		nonces: map[string]time.Time{},
		tokens: map[string]tokenInfo{},
		chat:   chatState{lastSend: map[string]time.Time{}, seen: map[string]seenInfo{}},
		voice:  newVoiceHub(),
	}
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/challenge", s.handleChallenge)
	mux.HandleFunc("POST /v1/auth", s.handleAuth)
	mux.HandleFunc("PUT /v1/profile", s.handlePut)
	mux.HandleFunc("GET /v1/profiles", s.handleGet)
	mux.HandleFunc("POST /v1/chat", s.handleChatSend)
	mux.HandleFunc("GET /v1/chat", s.handleChatGet)
	mux.HandleFunc("PUT /v1/emote", s.handleEmotePut)
	mux.HandleFunc("GET /v1/emotes", s.handleEmotesGet)
	mux.HandleFunc("GET /v1/voice", s.handleVoice)
	mux.HandleFunc("PUT /v1/card", s.handleCardPut)
	mux.HandleFunc("GET /v1/card", s.handleCardGet)
	mux.HandleFunc("GET /v1/cards", s.handleCardSearch)
	mux.HandleFunc("POST /v1/share", s.handleSharePut)
	mux.HandleFunc("GET /v1/share/{code}", s.handleShareGet)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func normUUID(s string) (string, bool) {
	s = strings.ToLower(strings.ReplaceAll(strings.TrimSpace(s), "-", ""))
	return s, uuidRe.MatchString(s)
}

// Deja solo claves conocidas y valores cortos sin caracteres raros.
func cleanProfile(in map[string]string) (profile, error) {
	out := profile{}
	for k, v := range in {
		if !allowedKeys[k] {
			continue
		}
		if !utf8.ValidString(v) || utf8.RuneCountInString(v) > maxValue {
			return nil, errors.New("valor no valido en " + k)
		}
		for _, r := range v {
			if unicode.IsControl(r) {
				return nil, errors.New("valor no valido en " + k)
			}
		}
		out[k] = v
	}
	return out, nil
}

func (s *server) purgeLocked() {
	now := s.now()
	for k, exp := range s.nonces {
		if now.After(exp) {
			delete(s.nonces, k)
		}
	}
	for k, t := range s.tokens {
		if now.After(t.exp) {
			delete(s.tokens, k)
		}
	}
}

func (s *server) gc() {
	for {
		time.Sleep(time.Minute)
		s.mu.Lock()
		s.purgeLocked()
		s.mu.Unlock()
	}
}

// GET /v1/challenge -> {"nonce": "..."}  (texto de un solo uso para el "join" de Mojang)
func (s *server) handleChallenge(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if len(s.nonces) >= maxNonces/2 {
		s.purgeLocked()
	}
	if len(s.nonces) >= maxNonces {
		s.mu.Unlock()
		fail(w, http.StatusServiceUnavailable, "demasiadas peticiones, intenta en un momento")
		return
	}
	n := randHex(16)
	s.nonces[n] = s.now().Add(nonceTTL)
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]string{"nonce": n})
}

func (s *server) hasJoined(name, nonce string) (string, error) {
	u := s.mojang + "/session/minecraft/hasJoined?username=" + url.QueryEscape(name) + "&serverId=" + url.QueryEscape(nonce)
	resp, err := s.hc.Get(u)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return "", errNotJoined
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Mojang respondio %d", resp.StatusCode)
	}
	var out struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&out); err != nil {
		return "", err
	}
	id, ok := normUUID(out.ID)
	if !ok || !strings.EqualFold(out.Name, name) {
		return "", errNotJoined
	}
	return id, nil
}

// POST /v1/auth {"name","nonce"} -> {"token","uuid","expires"}
func (s *server) handleAuth(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name  string `json:"name"`
		Nonce string `json:"nonce"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&in); err != nil || !nameRe.MatchString(in.Name) {
		fail(w, http.StatusBadRequest, "datos invalidos")
		return
	}
	// El texto se gasta ANTES de preguntarle a Mojang: asi no se puede reutilizar (ni con peticiones simultaneas).
	s.mu.Lock()
	exp, ok := s.nonces[in.Nonce]
	delete(s.nonces, in.Nonce)
	s.mu.Unlock()
	if !ok || s.now().After(exp) {
		fail(w, http.StatusUnauthorized, "texto de verificacion invalido o vencido")
		return
	}
	id, err := s.hasJoined(in.Name, in.Nonce)
	if errors.Is(err, errNotJoined) {
		fail(w, http.StatusUnauthorized, "Mojang no confirmo tu identidad")
		return
	}
	if err != nil {
		log.Printf("auth: %v", err)
		fail(w, http.StatusBadGateway, "no se pudo hablar con Mojang")
		return
	}
	if !s.isPremium(id, in.Name) {
		fail(w, http.StatusForbidden, "los cosmeticos compartidos son solo para premium")
		return
	}
	tok := randHex(32)
	exp = s.now().Add(tokenTTL)
	s.mu.Lock()
	if len(s.tokens) >= maxTokens {
		s.purgeLocked()
	}
	if len(s.tokens) >= maxTokens {
		s.mu.Unlock()
		fail(w, http.StatusServiceUnavailable, "servidor lleno")
		return
	}
	s.tokens[tok] = tokenInfo{uuid: id, name: in.Name, exp: exp}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"token": tok, "uuid": id, "expires": exp.Unix()})
}

// Con LELELAY_PREMIUM_FILE, solo entran los jugadores de esa lista (un UUID o nombre por linea, # = comentario).
// Se relee en cada ingreso, asi puedes agregar gente sin reiniciar. Sin archivo configurado, entra cualquier
// cuenta de Minecraft original (Mojang ya verifico que el jugador es real).
func (s *server) isPremium(id, name string) bool {
	if s.premiumFile == "" {
		return true
	}
	b, err := os.ReadFile(s.premiumFile)
	if err != nil {
		log.Printf("lista premium: %v", err)
		return false
	}
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if u, ok := normUUID(line); ok {
			if u == id {
				return true
			}
			continue
		}
		if strings.EqualFold(line, name) {
			return true
		}
	}
	return false
}

func (s *server) authedInfo(r *http.Request) (tokenInfo, bool) {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		return tokenInfo{}, false
	}
	tok := strings.TrimSpace(h[len("Bearer "):])
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tokens[tok]
	if !ok || s.now().After(t.exp) {
		delete(s.tokens, tok)
		return tokenInfo{}, false
	}
	return t, true
}

func (s *server) authed(r *http.Request) (string, bool) {
	t, ok := s.authedInfo(r)
	return t.uuid, ok
}

// PUT /v1/profile {"data":{...}}  -> guarda el perfil del dueno del token (nadie puede escribir el de otro)
func (s *server) handlePut(w http.ResponseWriter, r *http.Request) {
	t, ok := s.authedInfo(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	uuid := t.uuid
	var in struct {
		Data map[string]string `json:"data"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxProfile)).Decode(&in); err != nil || in.Data == nil {
		fail(w, http.StatusBadRequest, "datos invalidos")
		return
	}
	p, err := cleanProfile(in.Data)
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.st.put(uuid, p); err != nil {
		log.Printf("guardar perfil: %v", err)
		fail(w, http.StatusInternalServerError, "no se pudo guardar")
		return
	}
	// En servidores no premium el juego le da otro UUID a cada jugador (sale del nombre):
	// se guarda tambien con ese para que los demas lo encuentren.
	if err := s.st.put(offlineUUID(t.name), p); err != nil {
		log.Printf("guardar perfil offline: %v", err)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// Mismo UUID que calcula Minecraft en modo offline: MD5 de "OfflinePlayer:<nombre>", version 3.
func offlineUUID(name string) string {
	h := md5.Sum([]byte("OfflinePlayer:" + name))
	h[6] = h[6]&0x0f | 0x30
	h[8] = h[8]&0x3f | 0x80
	return hex.EncodeToString(h[:])
}

// GET /v1/profiles?uuids=a,b,c -> {"profiles":{"a":{...}}}  (solo los que existen)
func (s *server) handleGet(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authed(r); !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	raw := strings.Split(r.URL.Query().Get("uuids"), ",")
	if len(raw) > maxUUIDs {
		fail(w, http.StatusBadRequest, "demasiados jugadores")
		return
	}
	out := map[string]profile{}
	for _, x := range raw {
		id, ok := normUUID(x)
		if !ok {
			continue
		}
		if p, found := s.st.get(id); found {
			out[id] = p
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"profiles": out})
}

// ---------- chat de jugadores de Lelelay ----------
// Solo entra quien tiene token, y el token solo lo da /v1/auth: Mojang confirma que la cuenta es original
// (y, si hay LELELAY_PREMIUM_FILE, que ademas esta en tu lista). Los mensajes viven en memoria: si el servidor
// se reinicia (Render gratis lo duerme) el historial empieza de cero.

const (
	maxChatText   = 200
	maxChatKeep   = 200
	chatFirstLoad = 50
	onlineWindow  = 30 * time.Second
	chatMinGap    = 800 * time.Millisecond
)

type chatMsg struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
	UUID string `json:"uuid"`
	Text string `json:"text"`
	Time int64  `json:"time"`
}

type seenInfo struct {
	name string
	at   time.Time
}

type chatState struct {
	mu       sync.Mutex
	msgs     []chatMsg
	seq      int64
	lastSend map[string]time.Time
	seen     map[string]seenInfo
}

func cleanChatText(in string) (string, error) {
	t := strings.TrimSpace(in)
	if t == "" {
		return "", errors.New("mensaje vacio")
	}
	if !utf8.ValidString(t) || utf8.RuneCountInString(t) > maxChatText {
		return "", errors.New("mensaje demasiado largo (maximo 200 letras)")
	}
	for _, r := range t {
		if unicode.IsControl(r) {
			return "", errors.New("el mensaje tiene caracteres no permitidos")
		}
	}
	return t, nil
}

// POST /v1/chat {"text":"..."} -> {"ok":true}
func (s *server) handleChatSend(w http.ResponseWriter, r *http.Request) {
	t, ok := s.authedInfo(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	var in struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in); err != nil {
		fail(w, http.StatusBadRequest, "datos invalidos")
		return
	}
	text, err := cleanChatText(in.Text)
	if err != nil {
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	now := s.now()
	c := &s.chat
	c.mu.Lock()
	if last, had := c.lastSend[t.uuid]; had && now.Sub(last) < chatMinGap {
		c.mu.Unlock()
		fail(w, http.StatusTooManyRequests, "mas despacio")
		return
	}
	c.lastSend[t.uuid] = now
	c.seq++
	c.msgs = append(c.msgs, chatMsg{ID: c.seq, Name: t.name, UUID: t.uuid, Text: text, Time: now.Unix()})
	if len(c.msgs) > maxChatKeep {
		c.msgs = append([]chatMsg(nil), c.msgs[len(c.msgs)-maxChatKeep:]...)
	}
	c.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// GET /v1/chat?after=N -> {"messages":[...],"online":["Steve",...]}
// Sin "after" (o 0) devuelve los ultimos mensajes. Quien consulta cuenta como conectado unos segundos.
func (s *server) handleChatGet(w http.ResponseWriter, r *http.Request) {
	t, ok := s.authedInfo(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	now := s.now()
	c := &s.chat
	out := []chatMsg{}
	online := []string{}
	c.mu.Lock()
	c.seen[t.uuid] = seenInfo{name: t.name, at: now}
	if after <= 0 {
		start := len(c.msgs) - chatFirstLoad
		if start < 0 {
			start = 0
		}
		out = append(out, c.msgs[start:]...)
	} else {
		for _, m := range c.msgs {
			if m.ID > after {
				out = append(out, m)
			}
		}
	}
	for id, v := range c.seen {
		age := now.Sub(v.at)
		if age > time.Minute {
			delete(c.seen, id)
			continue
		}
		if age <= onlineWindow {
			online = append(online, v.name)
		}
	}
	c.mu.Unlock()
	sort.Strings(online)
	writeJSON(w, http.StatusOK, map[string]any{"messages": out, "online": online})
}

// ---------- tarjetas de perfil (foto y biografia) ----------
// Se guardan en tarjetas.json, junto a perfiles.json. Cada jugador solo puede escribir la suya.

const (
	maxBio     = 60
	maxPhoto   = 16000 // letras en base64
	maxCards   = 5000
	maxResults = 20
)

type card struct {
	Name    string `json:"name"`
	Bio     string `json:"bio"`
	Photo   string `json:"photo,omitempty"` // JPEG en base64
	Minutes int    `json:"minutes"`         // horas jugadas, en minutos (las informa el launcher)
}

func (s *server) cardPath() string {
	return filepath.Join(filepath.Dir(s.st.path), "tarjetas.json")
}

// Llamar con cardMu tomado.
func (s *server) loadCards() (map[string]card, error) {
	cards := map[string]card{}
	b, err := os.ReadFile(s.cardPath())
	if errors.Is(err, os.ErrNotExist) {
		return cards, nil
	}
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(b, &cards)
	return cards, err
}

// PUT /v1/card {"bio":"...","photo":"<jpeg base64>"}  (los dos vacios = borrar mi tarjeta)
func (s *server) handleCardPut(w http.ResponseWriter, r *http.Request) {
	t, ok := s.authedInfo(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	var in card
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32768)).Decode(&in); err != nil {
		fail(w, http.StatusBadRequest, "datos invalidos")
		return
	}
	if in.Minutes < 0 || in.Minutes > 10*365*24*60 {
		fail(w, http.StatusBadRequest, "horas no validas")
		return
	}
	if !utf8.ValidString(in.Bio) || utf8.RuneCountInString(in.Bio) > maxBio || strings.IndexFunc(in.Bio, unicode.IsControl) >= 0 {
		fail(w, http.StatusBadRequest, "biografia no valida")
		return
	}
	if in.Photo != "" {
		img, err := base64.StdEncoding.DecodeString(in.Photo)
		if err != nil || len(in.Photo) > maxPhoto || http.DetectContentType(img) != "image/jpeg" {
			fail(w, http.StatusBadRequest, "foto no valida")
			return
		}
	}
	s.cardMu.Lock()
	defer s.cardMu.Unlock()
	cards, err := s.loadCards()
	if err == nil {
		if in.Bio == "" && in.Photo == "" {
			delete(cards, t.uuid)
		} else if _, had := cards[t.uuid]; !had && len(cards) >= maxCards {
			fail(w, http.StatusServiceUnavailable, "servidor lleno")
			return
		} else {
			cards[t.uuid] = card{Name: t.name, Bio: in.Bio, Photo: in.Photo, Minutes: in.Minutes}
		}
		var b []byte
		if b, err = json.Marshal(cards); err == nil {
			tmp := s.cardPath() + ".tmp"
			if err = os.WriteFile(tmp, b, 0o600); err == nil {
				err = os.Rename(tmp, s.cardPath())
			}
		}
	}
	if err != nil {
		log.Printf("guardar tarjeta: %v", err)
		fail(w, http.StatusInternalServerError, "no se pudo guardar")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *server) readCards(w http.ResponseWriter, r *http.Request) (map[string]card, bool) {
	if _, ok := s.authed(r); !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return nil, false
	}
	s.cardMu.Lock()
	defer s.cardMu.Unlock()
	cards, err := s.loadCards()
	if err != nil {
		log.Printf("leer tarjetas: %v", err)
		fail(w, http.StatusInternalServerError, "no se pudo leer")
		return nil, false
	}
	// LELELAY_BLOCKED="Nombre1,Nombre2" (o UUIDs) en Render oculta esos perfiles.
	for _, x := range strings.Split(os.Getenv("LELELAY_BLOCKED"), ",") {
		x = strings.TrimSpace(x)
		for id, c := range cards {
			if x != "" && (strings.EqualFold(c.Name, x) || strings.EqualFold(id, x)) {
				delete(cards, id)
			}
		}
	}
	return cards, true
}

// GET /v1/card?name=Steve -> {"name","bio","photo"}
func (s *server) handleCardGet(w http.ResponseWriter, r *http.Request) {
	cards, ok := s.readCards(w, r)
	if !ok {
		return
	}
	name := r.URL.Query().Get("name")
	for _, c := range cards {
		if strings.EqualFold(c.Name, name) {
			writeJSON(w, http.StatusOK, c)
			return
		}
	}
	fail(w, http.StatusNotFound, "ese jugador no tiene perfil")
}

// GET /v1/cards?q=ste -> {"names":["Steve",...]}
func (s *server) handleCardSearch(w http.ResponseWriter, r *http.Request) {
	cards, ok := s.readCards(w, r)
	if !ok {
		return
	}
	q := strings.ToLower(r.URL.Query().Get("q"))
	names := []string{}
	for _, c := range cards {
		if q != "" && strings.Contains(strings.ToLower(c.Name), q) {
			names = append(names, c.Name)
		}
	}
	sort.Strings(names)
	if len(names) > maxResults {
		names = names[:maxResults]
	}
	writeJSON(w, http.StatusOK, map[string]any{"names": names})
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// ---------- emotes (F10 en el cliente) ----------
// Viven solo en memoria y duran poco: el cliente renueva cada pocos segundos mientras el emote sigue activo.

const (
	emoteTTL    = 15 * time.Second
	emoteMaxLen = 16
)

var emoteIDRe = regexp.MustCompile(`^[a-z0-9_]{1,16}$`)

type emoteInfo struct {
	id    string
	start time.Time
	seen  time.Time
}

type emoteOut struct {
	ID  string `json:"id"`
	Age int64  `json:"age"` // milisegundos desde que empezo
}

// PUT /v1/emote {"id":"saludar"}  (id vacio = terminar el emote)
func (s *server) handleEmotePut(w http.ResponseWriter, r *http.Request) {
	uuid, ok := s.authed(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	var in struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256)).Decode(&in); err != nil {
		fail(w, http.StatusBadRequest, "datos invalidos")
		return
	}
	if in.ID != "" && !emoteIDRe.MatchString(in.ID) {
		fail(w, http.StatusBadRequest, "emote no valido")
		return
	}
	now := s.now()
	s.emoMu.Lock()
	if s.emotes == nil {
		s.emotes = map[string]emoteInfo{}
	}
	if in.ID == "" {
		delete(s.emotes, uuid)
	} else {
		cur, had := s.emotes[uuid]
		if had && cur.id == in.ID && now.Sub(cur.seen) < emoteTTL {
			cur.seen = now
			s.emotes[uuid] = cur
		} else {
			s.emotes[uuid] = emoteInfo{id: in.ID, start: now, seen: now}
		}
	}
	if len(s.emotes) > 2000 {
		for k, v := range s.emotes {
			if now.Sub(v.seen) >= emoteTTL {
				delete(s.emotes, k)
			}
		}
	}
	s.emoMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// GET /v1/emotes?uuids=a,b,c -> {"emotes":{"a":{"id":"saludar","age":1200}}}  (solo los que estan haciendo un emote)
func (s *server) handleEmotesGet(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authed(r); !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	raw := strings.Split(r.URL.Query().Get("uuids"), ",")
	if len(raw) > maxUUIDs {
		fail(w, http.StatusBadRequest, "demasiados jugadores")
		return
	}
	now := s.now()
	out := map[string]emoteOut{}
	s.emoMu.Lock()
	for _, x := range raw {
		id, ok := normUUID(x)
		if !ok {
			continue
		}
		if e, found := s.emotes[id]; found && now.Sub(e.seen) < emoteTTL {
			out[id] = emoteOut{ID: e.id, Age: now.Sub(e.start).Milliseconds()}
		}
	}
	s.emoMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"emotes": out})
}

func main() {
	addr := flag.String("addr", env("LELELAY_ADDR", ":"+env("PORT", "8080")), "direccion donde escuchar")
	data := flag.String("data", env("LELELAY_DATA", "datos"), "carpeta donde guardar los perfiles")
	cert := flag.String("cert", "", "certificado TLS (opcional; si no, usa un proxy con https)")
	key := flag.String("key", "", "clave TLS (opcional)")
	flag.Parse()

	st, err := newStore(filepath.Join(*data, "perfiles.json"))
	if err != nil {
		log.Fatal(err)
	}
	s := newServer(st, env("MOJANG_SESSION_URL", "https://sessionserver.mojang.com"))
	s.premiumFile = env("LELELAY_PREMIUM_FILE", "")
	shareDir = filepath.Join(*data, "compartidos")
	go s.gc()
	srv := &http.Server{
		Addr:              *addr,
		Handler:           s.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("Servidor de cosmeticos escuchando en %s", *addr)
	if *cert != "" && *key != "" {
		log.Fatal(srv.ListenAndServeTLS(*cert, *key))
	}
	log.Fatal(srv.ListenAndServe())
}

// ---- Perfiles compartidos por codigo (solo lista de mods y configs, nunca .jar) ----

const (
	shareMaxBody    = 1 << 20
	shareTTL        = 30 * 24 * time.Hour
	shareMaxPerUser = 10
	shareMaxTotal   = 500
	shareAlphabet   = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz123456789" // sin 0, O, I ni l
	shareCodeLen    = 9
)

var (
	shareDir    = "datos/compartidos"
	shareMu     sync.Mutex
	shareCodeRe = regexp.MustCompile(`^[A-HJ-NP-Za-km-z1-9]{9}$`)
)

func newShareCode() (string, error) {
	max := big.NewInt(int64(len(shareAlphabet)))
	out := make([]byte, shareCodeLen)
	for i := range out {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			return "", err
		}
		out[i] = shareAlphabet[n.Int64()]
	}
	return string(out), nil
}

// limpiarCompartidos borra los vencidos y los mas viejos de quien ya llego a su limite.
// Los archivos se llaman CODIGO.uuid.json
func limpiarCompartidos(uuid string) (total int) {
	ents, _ := os.ReadDir(shareDir)
	var mine []os.FileInfo
	for _, e := range ents {
		info, err := e.Info()
		if err != nil {
			continue
		}
		if time.Since(info.ModTime()) > shareTTL {
			os.Remove(filepath.Join(shareDir, e.Name()))
			continue
		}
		total++
		if strings.HasSuffix(e.Name(), "."+uuid+".json") {
			mine = append(mine, info)
		}
	}
	for len(mine) >= shareMaxPerUser {
		old := 0
		for i := range mine {
			if mine[i].ModTime().Before(mine[old].ModTime()) {
				old = i
			}
		}
		os.Remove(filepath.Join(shareDir, mine[old].Name()))
		mine = append(mine[:old], mine[old+1:]...)
		total--
	}
	return total
}

// POST /v1/share  -> {"code":"Sjxhfhfh1"}
func (s *server) handleSharePut(w http.ResponseWriter, r *http.Request) {
	uuid, ok := s.authed(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	var pack map[string]json.RawMessage
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, shareMaxBody)).Decode(&pack); err != nil || pack["version"] == nil {
		fail(w, http.StatusBadRequest, "perfil no valido o demasiado grande")
		return
	}
	b, err := json.Marshal(pack)
	if err != nil {
		fail(w, http.StatusBadRequest, "perfil no valido")
		return
	}
	code, err := newShareCode()
	if err != nil {
		fail(w, http.StatusInternalServerError, "no se pudo crear el codigo")
		return
	}
	shareMu.Lock()
	defer shareMu.Unlock()
	if err := os.MkdirAll(shareDir, 0o755); err != nil {
		fail(w, http.StatusInternalServerError, "no se pudo guardar")
		return
	}
	if limpiarCompartidos(uuid) >= shareMaxTotal {
		fail(w, http.StatusServiceUnavailable, "no hay espacio para mas perfiles compartidos")
		return
	}
	if err := os.WriteFile(filepath.Join(shareDir, code+"."+uuid+".json"), b, 0o600); err != nil {
		fail(w, http.StatusInternalServerError, "no se pudo guardar")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"code": code})
}

// GET /v1/share/{code}
func (s *server) handleShareGet(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authed(r); !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	code := r.PathValue("code")
	if !shareCodeRe.MatchString(code) {
		fail(w, http.StatusNotFound, "no existe")
		return
	}
	shareMu.Lock()
	defer shareMu.Unlock()
	found, _ := filepath.Glob(filepath.Join(shareDir, code+".*.json"))
	if len(found) != 1 {
		fail(w, http.StatusNotFound, "no existe")
		return
	}
	info, err := os.Stat(found[0])
	if err != nil || time.Since(info.ModTime()) > shareTTL {
		fail(w, http.StatusNotFound, "no existe")
		return
	}
	b, err := os.ReadFile(found[0])
	if err != nil {
		fail(w, http.StatusNotFound, "no existe")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Write(b)
}
