package config

import (
	"io"
	"log/slog"
	"net/http"

	"metastablelab/internal/httpx"
)

// AdminHandler serves POST /admin/config: validate the pushed JSON config,
// swap it in atomically, then call apply so the service can resize pools
// or reconfigure policies. An invalid config is rejected with 400 and the
// old config stays in place, so a bad experiment file cannot half-apply.
func AdminHandler(h *Holder, log *slog.Logger, apply func(*Config)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		c, err := DecodeJSON(body)
		if err != nil {
			log.Warn("rejected config", "err", err)
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		h.Set(c)
		if apply != nil {
			apply(c)
		}
		log.Info("config updated", "mitigations", c.Mitigations)
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
}
