// Command cache is an in-memory LRU cache in front of the database.
//
// Its hit rate decides how much load reaches the database: at about a 90%
// hit rate the DB sees a tenth of the traffic. A cache flush (restart,
// deploy, eviction storm) instantly multiplies DB load by about 10. That
// makes it the classic trigger for a metastable failure.
package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"metastablelab/internal/config"
	"metastablelab/internal/httpx"
	"metastablelab/internal/logx"
	"metastablelab/internal/metrics"
)

func main() {
	addr := flag.String("addr", ":18060", "listen address")
	cfgPath := flag.String("config", "configs/system.yaml", "path to system.yaml")
	flag.Parse()

	log := logx.New("cache")
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		log.Error("config", "err", err)
		return
	}
	holder := config.NewHolder(cfg)
	c := newLRU(cfg.Cache.Capacity, config.Ms(cfg.Cache.TTLMs))
	reg := metrics.NewRegistry("cache")
	hits, misses, sets := reg.Counter("hits"), reg.Counter("misses"), reg.Counter("sets")
	flushes := reg.Counter("flushes")
	reg.Gauge("size", func() float64 { return float64(c.Len()) })

	mux := http.NewServeMux()
	mux.HandleFunc("GET /get", func(w http.ResponseWriter, r *http.Request) {
		if v, ok := c.Get(r.URL.Query().Get("key")); ok {
			hits.Add(1)
			_, _ = w.Write([]byte(v))
			return
		}
		misses.Add(1)
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("POST /set", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		val, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		if key == "" || err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "want ?key= and a body")
			return
		}
		c.Set(key, string(val))
		sets.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /admin/flush", func(w http.ResponseWriter, _ *http.Request) {
		n := c.Flush()
		flushes.Add(1)
		log.Info("cache flushed", "entries", n)
		httpx.WriteJSON(w, http.StatusOK, map[string]int{"flushed": n})
	})
	// Pre-warming loads the hot set directly, the way production systems
	// warm a cache before taking traffic. Without it every experiment would
	// start with a cold cache, which is itself one of the triggers we study.
	mux.HandleFunc("POST /admin/prewarm", func(w http.ResponseWriter, r *http.Request) {
		n, err := strconv.Atoi(r.URL.Query().Get("count"))
		if err != nil || n < 0 {
			httpx.WriteError(w, http.StatusBadRequest, "want ?count=N")
			return
		}
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("h%d", i)
			c.Set(k, "v:"+k)
		}
		log.Info("cache prewarmed", "keys", n)
		httpx.WriteJSON(w, http.StatusOK, map[string]int{"prewarmed": n, "size": c.Len()})
	})
	mux.HandleFunc("POST /admin/config", config.AdminHandler(holder, log, func(nc *config.Config) {
		c.Resize(nc.Cache.Capacity, config.Ms(nc.Cache.TTLMs))
	}))
	mux.HandleFunc("POST /admin/reset", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]int{"flushed": c.Flush()})
	})
	mux.HandleFunc("GET /metrics", reg.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	httpx.Serve(httpx.NewServer(*addr, mux), log)
}
