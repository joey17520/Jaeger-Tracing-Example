package health

import (
	"net/http"
	"sync/atomic"

	"github.com/gin-gonic/gin"
)

type Handler struct {
	ready *atomic.Value
}

func NewHandler() *Handler {
	ready := &atomic.Value{}
	ready.Store(false)
	return &Handler{ready: ready}
}

func (h *Handler) SetReady(ready bool) {
	h.ready.Store(ready)
}

func (h *Handler) Liveness(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":    "alive",
		"timestamp": c.GetTime("timestamp"),
	})
}

func (h *Handler) Readiness(c *gin.Context) {
	if h.ready.Load().(bool) {
		c.JSON(http.StatusOK, gin.H{
			"status":    "ready",
			"timestamp": c.GetTime("timestamp"),
		})
	} else {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"status":    "not ready",
			"timestamp": c.GetTime("timestamp"),
		})
	}
}
