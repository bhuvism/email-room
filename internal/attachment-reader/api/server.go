package api

import (
	"math"
	"net/http"
	"strconv"

	"emailroom/internal/attachment-reader/sqsconsumer"
	"emailroom/internal/attachment-reader/worker"

	"github.com/gin-gonic/gin"
)

type Server struct {
	router   *gin.Engine
	pool     *worker.Pool
	consumer *sqsconsumer.Consumer
}

// New builds the server. consumer is nil when emails come from a workflow and not from SQS.
func New(pool *worker.Pool, consumer *sqsconsumer.Consumer, records Records) *Server {
	gin.SetMode(gin.ReleaseMode)
	s := &Server{
		router:   gin.New(),
		pool:     pool,
		consumer: consumer,
	}
	s.router.Use(gin.Recovery())
	s.routes(records)
	return s
}

func (s *Server) Engine() http.Handler {
	return s.router
}

func (s *Server) routes(records Records) {
	root := s.router.Group("/services/email-attachment")
	root.GET("/health", s.health)

	v1 := root.Group("/api/v1")
	v1.GET("/metrics", s.metrics)
	v1.GET("/queue-depth", s.queueDepth)
	v1.GET("/scaling", s.scaling)
	emailRoutes(v1, s.pool, records)
}

func (s *Server) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":         "ok",
		"active_workers": s.pool.ActiveWorkers(),
	})
}

func (s *Server) metrics(c *gin.Context) {
	processed, errors := s.pool.Stats()
	c.JSON(http.StatusOK, gin.H{
		"active_workers":     s.pool.ActiveWorkers(),
		"messages_processed": processed,
		"errors":             errors,
	})
}

// scaling is an observability endpoint that shows current processing throughput
// and estimated drain time. Not used as a KEDA trigger — scaling is handled by
// the static SQS queue-length scaler. Useful for dashboards and debugging.
func (s *Server) scaling(c *gin.Context) {
	const defaultTargetMs = 60000.0

	targetMs := defaultTargetMs
	if raw := c.Query("target_ms"); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil && v > 0 {
			targetMs = v
		}
	}

	ctx := c.Request.Context()
	depthStr, err := s.consumer.QueueDepth(ctx)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	depth, _ := strconv.ParseFloat(depthStr, 64)

	avgMs := s.pool.AvgProcessingMs()

	var desiredReplicas float64
	if avgMs > 0 && depth > 0 {
		msgsPerPod := targetMs / avgMs
		desiredReplicas = math.Ceil(depth / msgsPerPod)
	}
	// Ensure at least 1 replica if there's any queue depth.
	if depth > 0 && desiredReplicas < 1 {
		desiredReplicas = 1
	}

	occ := s.pool.Occupancy()
	c.JSON(http.StatusOK, gin.H{
		"desired_replicas":     desiredReplicas,
		"queue_depth":          depth,
		"avg_processing_ms":    math.Round(avgMs*100) / 100, // small messages
		"target_processing_ms": targetMs,

		// Per-class service time (W): small and large differ ~100:1, so a
		// blended average would mislead in both directions.
		"avg_processing_ms_large": math.Round(s.pool.AvgProcessingMsLarge()*100) / 100,

		// Admission occupancy. Sustained saturation means pods, not
		// goroutines, are the shortage.
		"bytes_in_use":  occ.BytesInUse,
		"byte_budget":   occ.BudgetBytes,
		"large_in_use":  occ.LargeInUse,
		"large_lanes":   occ.LargeLanes,
		"messages_held": s.pool.ActiveWorkers(),
		"max_messages":  s.pool.MaxConcurrent(),
	})
}

func (s *Server) queueDepth(c *gin.Context) {
	depth, err := s.consumer.QueueDepth(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"approximate_messages": depth,
	})
}
