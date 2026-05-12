package main

import (
	"flag"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type Queue struct {
	sync.Mutex
	items   []string
	waiters []chan string
}

type Broker struct {
	sync.Mutex
	q map[string]*Queue
}

func (b *Broker) get(n string) *Queue {
	b.Lock()
	defer b.Unlock()
	if b.q[n] == nil {
		b.q[n] = &Queue{items: make([]string, 0), waiters: make([]chan string, 0)}
	}
	return b.q[n]
}

func (q *Queue) Push(m string) {
	q.Lock()
	defer q.Unlock()
	for len(q.waiters) > 0 {
		ch := q.waiters[0]
		q.waiters = q.waiters[1:]
		select {
		case ch <- m:
			return
		default:
		}
	}
	q.items = append(q.items, m)
}

func (q *Queue) Pop(d time.Duration) (string, bool) {
	q.Lock()
	if len(q.items) > 0 {
		m := q.items[0]
		q.items = q.items[1:]
		q.Unlock()
		return m, true
	}
	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch)
	q.Unlock()
	select {
	case m := <-ch:
		return m, true
	case <-time.After(d):
	}
	q.Lock()
	for i, c := range q.waiters {
		if c == ch {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			break
		}
	}
	q.Unlock()
	return "", false
}

var broker = &Broker{q: make(map[string]*Queue)}

func h(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	if name == "" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case "PUT":
		v := r.URL.Query().Get("v")
		if v == "" {
			http.Error(w, "", http.StatusBadRequest)
			return
		}
		broker.get(name).Push(v)
		w.WriteHeader(200)
	case "GET":
		t := 0 * time.Second
		if s := r.URL.Query().Get("timeout"); s != "" {
			if n, e := strconv.Atoi(s); e == nil && n > 0 {
				t = time.Duration(n) * time.Second
			}
		}
		if m, ok := broker.get(name).Pop(t); ok {
			w.Write([]byte(m))
		} else {
			http.Error(w, "", 404)
		}
	default:
		http.Error(w, "", 405)
	}
}

func main() {
	p := flag.String("port", "8080", "port")
	flag.Parse()
	http.HandleFunc("/", h)
	http.ListenAndServe(":"+*p, nil)
}
