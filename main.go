// Servidor de cosmeticos compartidos de Lelelay.
//
// Guarda lo que lleva puesto cada jugador y se lo entrega a los demas clientes.
// La identidad se verifica con Mojang: el launcher hace "join" en la sesion de Mojang con un texto aleatorio
// que da este servidor, y el servidor comprueba con "hasJoined" que ese jugador de verdad lo hizo.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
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
	st     *store
	mojang string
	premiumFile string // opcional: lista de jugadores premium de Lelelay; vacio = cualquier cuenta de Minecraft original
	hc     *http.Client
	now    func() time.Time

	mu     sync.Mutex
	nonces map[string]time.Time
	tokens map[string]tokenInfo

	chat chatState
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
	uuid, ok := s.authed(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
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
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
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

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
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
}// Servidor de cosmeticos compartidos de Lelelay.
//
// Guarda l// Servidor de cosmeticos compartidos de Lelelay.
//
// Guarda lo que lleva puesto cada jugador y se lo entrega a los demas clientes.
// La identidad se verifica con Mojang: el launcher hace "join" en la sesion de Mojang con un texto aleatorio
// que da este servidor, y el servidor comprueba con "hasJoined" que ese jugador de verdad lo hizo.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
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
	st     *store
	mojang string
	premiumFile string // opcional: lista de jugadores premium de Lelelay; vacio = cualquier cuenta de Minecraft original
	hc     *http.Client
	now    func() time.Time

	mu     sync.Mutex
	nonces map[string]time.Time
	tokens map[string]tokenInfo

	chat chatState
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
	uuid, ok := s.authed(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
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
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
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

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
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
}o que lleva puesto cada jugador y se lo entrega a los demas clientes.
// La identidad se verifica con Mojang: el launcher hace "join" en la sesion de Mojang con un texto aleatorio
// que da este servidor, y el servidor comprueba con "hasJoined" que ese jugador de verdad lo hizo.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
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
	exp  time.Time
}

type server struct {
	st     *store
	mojang string
	premiumFile string // opcional: lista de jugadores premium de Lelelay; vacio = cualquier cuenta de Minecraft original
	hc     *http.Client
	now    func() time.Time

	mu     sync.Mutex
	nonces map[string]time.Time
	tokens map[string]tokenInfo
}

func newServer(st *store, mojangURL string) *server {
	return &server{
		st:     st,
		mojang: strings.TrimRight(mojangURL, "/"),
		hc:     &http.Client{Timeout: 8 * time.Second},
		now:    time.Now,
		nonces: map[string]time.Time{},
		tokens: map[string]tokenInfo{},
	}
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/challenge", s.handleChallenge)
	mux.HandleFunc("POST /v1/auth", s.handleAuth)
	mux.HandleFunc("PUT /v1/profile", s.handlePut)
	mux.HandleFunc("GET /v1/profiles", s.handleGet)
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
	s.tokens[tok] = tokenInfo{uuid: id, exp: exp}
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

func (s *server) authed(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		return "", false
	}
	tok := strings.TrimSpace(h[len("Bearer "):])
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tokens[tok]
	if !ok || s.now().After(t.exp) {
		delete(s.tokens, tok)
		return "", false
	}
	return t.uuid, true
}

// PUT /v1/profile {"data":{...}}  -> guarda el perfil del dueno del token (nadie puede escribir el de otro)
func (s *server) handlePut(w http.ResponseWriter, r *http.Request) {
	uuid, ok := s.authed(r)
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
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
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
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

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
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
