package main

// Voice chat de Lelelay Client: relay de audio por WebSocket (solo libreria estandar, sin dependencias).
//
// GET /v1/voice?room=<hex>   (Authorization: Bearer <token>, el mismo token de los cosmeticos)
//   Cliente -> servidor (binario):  [1][x f32][y f32][z f32][rango u8][opus...]
//        rango 0 = global; opus vacio = "deje de hablar".
//   Servidor -> cliente (binario):  [2][uuid 16][nombreLen u8][nombre][x f32][y f32][z f32][rango u8][opus...]
// El servidor NO decodifica nada: solo reenvia a los demas de la misma sala (room = servidor de Minecraft).

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	voiceMaxFrame   = 1400             // bytes por mensaje (un frame Opus de 20 ms pesa ~60-130)
	voiceQueue      = 64               // frames pendientes por oyente; si se llena se descartan (oyente lento)
	voiceMaxConns   = 3000             // conexiones de voz simultaneas en todo el servidor
	voiceMaxPerRoom = 400              // conexiones por sala
	voicePingEvery  = 20 * time.Second // keep-alive (Render corta conexiones calladas)
	voiceReadIdle   = 70 * time.Second // sin ningun dato (ni pong) en este tiempo = se cierra
	voiceMaxPerSec  = 80               // frames por segundo permitidos por jugador (normal = 50)
	wsGUID          = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

var voiceRoomRe = regexp.MustCompile(`^[0-9a-f]{1,40}$`)

type vconn struct {
	c        net.Conn
	uuid     [16]byte
	name     string
	room     string
	out      chan []byte
	done     chan struct{}
	once     sync.Once
	wmu      sync.Mutex
	bucket   int
	bucketAt time.Time
}

type voiceHub struct {
	mu    sync.RWMutex
	rooms map[string]map[*vconn]struct{}
	byID  map[[16]byte]*vconn
	total int
}

func newVoiceHub() *voiceHub {
	return &voiceHub{rooms: map[string]map[*vconn]struct{}{}, byID: map[[16]byte]*vconn{}}
}

// write escribe un frame con candado (el escritor de audio y las respuestas a ping comparten el socket).
func (v *vconn) write(op byte, payload []byte) error {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	v.c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return wsWrite(v.c, op, payload)
}

func (v *vconn) close() {
	v.once.Do(func() {
		close(v.done)
		v.c.Close()
	})
}

// add mete al jugador en su sala. Si ya tenia otra conexion (otra ventana), la vieja se cierra.
func (h *voiceHub) add(v *vconn) error {
	h.mu.Lock()
	if old := h.byID[v.uuid]; old != nil {
		h.removeLocked(old)
		go old.close()
	}
	if h.total >= voiceMaxConns {
		h.mu.Unlock()
		return errors.New("servidor de voz lleno")
	}
	r := h.rooms[v.room]
	if r == nil {
		r = map[*vconn]struct{}{}
		h.rooms[v.room] = r
	}
	if len(r) >= voiceMaxPerRoom {
		h.mu.Unlock()
		return errors.New("sala llena")
	}
	r[v] = struct{}{}
	h.byID[v.uuid] = v
	h.total++
	h.mu.Unlock()
	return nil
}

func (h *voiceHub) removeLocked(v *vconn) {
	if r := h.rooms[v.room]; r != nil {
		if _, ok := r[v]; ok {
			delete(r, v)
			h.total--
			if len(r) == 0 {
				delete(h.rooms, v.room)
			}
		}
	}
	if h.byID[v.uuid] == v {
		delete(h.byID, v.uuid)
	}
}

func (h *voiceHub) remove(v *vconn) {
	h.mu.Lock()
	h.removeLocked(v)
	h.mu.Unlock()
}

// broadcast reenvia el frame a todos los de la sala menos al que habla.
func (h *voiceHub) broadcast(from *vconn, frame []byte) {
	h.mu.RLock()
	for o := range h.rooms[from.room] {
		if o == from {
			continue
		}
		select {
		case o.out <- frame:
		default: // oyente lento: se descarta este frame (mejor perder audio que atrasar todo)
		}
	}
	h.mu.RUnlock()
}

// ---------- WebSocket minimo (RFC 6455) ----------

func wsAccept(key string) string {
	sum := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func wsWrite(c net.Conn, op byte, payload []byte) error {
	var hdr [10]byte
	hdr[0] = 0x80 | op
	n := 2
	switch l := len(payload); {
	case l < 126:
		hdr[1] = byte(l)
	case l < 65536:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:], uint16(l))
		n = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:], uint64(l))
		n = 10
	}
	buf := make([]byte, 0, n+len(payload))
	buf = append(buf, hdr[:n]...)
	buf = append(buf, payload...)
	_, err := c.Write(buf)
	return err
}

// wsRead lee un mensaje completo (junta fragmentos). Devuelve opcode y datos.
func wsRead(r *bufio.Reader, c net.Conn, max int) (byte, []byte, error) {
	var msg []byte
	var msgOp byte
	for {
		c.SetReadDeadline(time.Now().Add(voiceReadIdle))
		b0, err := r.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		b1, err := r.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		fin, op := b0&0x80 != 0, b0&0x0f
		masked := b1&0x80 != 0
		l := uint64(b1 & 0x7f)
		if l == 126 {
			var x [2]byte
			if _, err = io.ReadFull(r, x[:]); err != nil {
				return 0, nil, err
			}
			l = uint64(binary.BigEndian.Uint16(x[:]))
		} else if l == 127 {
			var x [8]byte
			if _, err = io.ReadFull(r, x[:]); err != nil {
				return 0, nil, err
			}
			l = binary.BigEndian.Uint64(x[:])
		}
		if !masked || l > uint64(max) {
			return 0, nil, errors.New("frame invalido")
		}
		var mk [4]byte
		if _, err = io.ReadFull(r, mk[:]); err != nil {
			return 0, nil, err
		}
		data := make([]byte, l)
		if _, err = io.ReadFull(r, data); err != nil {
			return 0, nil, err
		}
		for i := range data {
			data[i] ^= mk[i&3]
		}
		if op >= 0x8 { // control (close / ping / pong)
			return op, data, nil
		}
		if op != 0 {
			msgOp = op
			msg = data
		} else {
			msg = append(msg, data...)
		}
		if len(msg) > max {
			return 0, nil, errors.New("mensaje muy grande")
		}
		if fin {
			return msgOp, msg, nil
		}
	}
}

// ---------- handler ----------

// GET /v1/voice
func (s *server) handleVoice(w http.ResponseWriter, r *http.Request) {
	info, ok := s.authedInfo(r)
	if !ok {
		// tambien aceptamos ?token= por si algun cliente no puede mandar cabeceras
		if t := r.URL.Query().Get("token"); t != "" {
			r2 := r.Clone(r.Context())
			r2.Header.Set("Authorization", "Bearer "+t)
			info, ok = s.authedInfo(r2)
		}
	}
	if !ok {
		fail(w, http.StatusUnauthorized, "no autorizado")
		return
	}
	room := strings.ToLower(r.URL.Query().Get("room"))
	if room == "" {
		room = "global"
	} else if !voiceRoomRe.MatchString(room) {
		fail(w, http.StatusBadRequest, "sala invalida")
		return
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || !strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		fail(w, http.StatusBadRequest, "se espera WebSocket")
		return
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		fail(w, http.StatusBadRequest, "falta Sec-WebSocket-Key")
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		fail(w, http.StatusInternalServerError, "sin hijack")
		return
	}
	raw, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	raw.SetDeadline(time.Time{}) // quita los timeouts del http.Server (si no, cortaria a los 10-15 s)
	rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + wsAccept(key) + "\r\n\r\n")
	if err := rw.Flush(); err != nil {
		raw.Close()
		return
	}

	v := &vconn{c: raw, name: info.name, room: room, out: make(chan []byte, voiceQueue), done: make(chan struct{}), bucketAt: time.Now()}
	if b, err := hex.DecodeString(info.uuid); err == nil && len(b) == 16 {
		copy(v.uuid[:], b)
	}
	if err := s.voice.add(v); err != nil {
		wsWrite(raw, 0x8, []byte{0x03, 0xe9})
		raw.Close()
		return
	}
	defer func() { s.voice.remove(v); v.close() }()

	// escritor: un solo goroutine escribe en el socket (frames de audio + pings)
	go func() {
		t := time.NewTicker(voicePingEvery)
		defer t.Stop()
		for {
			select {
			case <-v.done:
				return
			case f := <-v.out:
				if v.write(0x2, f) != nil {
					v.close()
					return
				}
			case <-t.C:
				if v.write(0x9, nil) != nil {
					v.close()
					return
				}
			}
		}
	}()

	nameB := []byte(v.name)
	if len(nameB) > 16 {
		nameB = nameB[:16]
	}
	for {
		op, data, err := wsRead(rw.Reader, raw, voiceMaxFrame)
		if err != nil {
			return
		}
		switch op {
		case 0x8: // close
			return
		case 0x9: // ping -> pong
			v.write(0xA, data)
		case 0x2:
			// [1][x][y][z][rango][opus...]
			if len(data) < 14 || data[0] != 1 {
				continue
			}
			now := time.Now()
			if now.Sub(v.bucketAt) >= time.Second {
				v.bucketAt, v.bucket = now, 0
			}
			if v.bucket++; v.bucket > voiceMaxPerSec {
				continue
			}
			out := make([]byte, 0, 1+16+1+len(nameB)+len(data)-1)
			out = append(out, 2)
			out = append(out, v.uuid[:]...)
			out = append(out, byte(len(nameB)))
			out = append(out, nameB...)
			out = append(out, data[1:]...)
			s.voice.broadcast(v, out)
		}
	}
}
