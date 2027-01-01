package api

import (
	"fmt"
	"log"
	"math"
	"net/http"
	"time"

	"emailroom/internal/email-reader/metrics"
	workerpool "emailroom/internal/email-reader/pool"
	"emailroom/internal/shared/handoff"
	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"
	"emailroom/internal/shared/redisstore"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// ScalingParams are the two policy knobs of the scaling rule
// C = (λ + B/T) × W × S.
type ScalingParams struct {
	DrainTargetSeconds float64 // T
	SafetyFactor       float64 // S
}

type Server struct {
	router    *gin.Engine
	redis     *redisstore.Store
	pool      *workerpool.Pool
	mongo     *mongostore.Store
	publisher handoff.Publisher
	scaling   ScalingParams
}

func New(redis *redisstore.Store, pool *workerpool.Pool, mongo *mongostore.Store, publisher handoff.Publisher, scaling ScalingParams) *Server {
	s := &Server{
		router:    gin.Default(),
		redis:     redis,
		pool:      pool,
		mongo:     mongo,
		publisher: publisher,
		scaling:   scaling,
	}
	s.registerRoutes()
	return s
}

func (s *Server) Engine() http.Handler {
	return s.router
}

func (s *Server) registerRoutes() {
	root := s.router.Group("/services/email-reader")
	root.GET("/health", s.healthCheck)

	v1 := root.Group("/api/v1")
	v1.GET("/workers", s.listWorkers)
	v1.GET("/email-config/:email", s.getEmailConfig)
	v1.POST("/ingest", s.ingestEmail)
	v1.GET("/scaling", s.scalingMetrics)
}

func (s *Server) healthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":         "ok",
		"active_workers": s.pool.ActiveCount(),
	})
}

func (s *Server) listWorkers(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"active_workers": s.pool.ActiveCount(),
	})
}

func (s *Server) getEmailConfig(c *gin.Context) {
	email := c.Param("email")
	cfg, err := s.redis.GetEmailConfig(c.Request.Context(), email)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if cfg == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "config not found for " + email})
		return
	}
	c.JSON(http.StatusOK, cfg)
}

// scalingMetrics is the KEDA metrics-api source. It measures work, not
// entities: the cluster-wide concurrency the arriving mail requires,
//
//	required_concurrency = (λ + B/T) × W × S
//
// computed from every pod's published λ, B and W (KEDA polls a Service that
// reaches one pod, so a per-pod figure would under-report by the replica
// count). The values are CLUSTER TOTALS, so the ScaledObject must use
// metricType "Value" with targetValue = concurrency_per_pod, and
// maxReplicaCount = read_mailboxes (a pod beyond that finds nothing to claim).
func (s *Server) scalingMetrics(c *gin.Context) {
	ctx := c.Request.Context()
	mailboxes, err := s.redis.TotalAccountCount(ctx)
	if err != nil {
		log.Printf("[api] total account count: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	cl, err := metrics.Aggregate(ctx, s.redis, s.scaling.DrainTargetSeconds, s.scaling.SafetyFactor)
	if err != nil {
		log.Printf("[api] aggregate scaling stats: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	round := func(v float64) float64 { return math.Round(v*100) / 100 }
	c.JSON(http.StatusOK, gin.H{
		"arrival_rate":         round(cl.Lambda),              // λ, msg/s, cluster-wide
		"pending_messages":     round(cl.Backlog),             // B, cluster-wide
		"avg_processing_ms":    round(cl.AvgProcessingMs),     // W
		"required_concurrency": round(cl.RequiredConcurrency), // C — KEDA reads this
		"concurrency_per_pod":  s.pool.Concurrency(),          // = KEDA targetValue
		"read_mailboxes":       mailboxes,                     // coverage floor / replica cap
		"reporting_pods":       cl.Pods,
		"active_workers":       s.pool.ActiveCount(),
	})
}

// IngestRequest is the JSON body for POST /api/v1/ingest.
type IngestRequest struct {
	UID             string   `json:"uid" binding:"required"`
	Account         string   `json:"account" binding:"required"`
	Subject         string   `json:"subject"`
	From            string   `json:"from"`
	To              []string `json:"to"`
	BodyHTML        string   `json:"body_html"`
	BodyPlainText   string   `json:"body_plaintext"`
	Provider        string   `json:"provider"`
	IntegrationType string   `json:"integration_type"`
	HasAttachments  bool     `json:"has_attachments"`
	AttachmentCount int      `json:"attachment_count"`
	HospitalID      int      `json:"hospital_id"`
	EmailConfigID   int      `json:"email_config_id"`
}

// ingestEmail accepts an email payload via HTTP, saves to MongoDB, and sends it on to attachment-reader.
// This simulates what the IMAP worker does — useful for testing via Postman.
func (s *Server) ingestEmail(c *gin.Context) {
	var req IngestRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	ctx := c.Request.Context()
	now := time.Now()
	appID := primitive.NewObjectID()

	doc := &models.EmailDocument{
		MongoID: appID.Hex(),
		Transaction: models.TransactionInfo{
			CreatedAt:   now,
			ExtractedAt: now,
		},
		Email: models.EmailInfo{
			UID:             req.UID,
			Account:         req.Account,
			ReceivedAt:      now,
			Subject:         req.Subject,
			From:            req.From,
			To:              req.To,
			CC:              []string{},
			BCC:             []string{},
			BodyHTML:        req.BodyHTML,
			BodyPlainText:   req.BodyPlainText,
			Provider:        req.Provider,
			IntegrationType: req.IntegrationType,
			HasAttachments:  req.HasAttachments,
			AttachmentCount: req.AttachmentCount,
		},
		Hospital: models.HospitalInfo{
			HospitalID:    req.HospitalID,
			EmailConfigID: req.EmailConfigID,
		},
		Attachments: []models.AttachmentInfo{},
		QC:          models.QCInfo{},
	}
	var msg *models.SQSEmailMessage
	if doc.Email.NeedsAttachmentProcessing() {
		msg = &models.SQSEmailMessage{
			MongoID:         doc.MongoID,
			EmailUUID:       doc.Email.UID,
			EmailProvider:   doc.Email.Provider,
			IntegrationType: doc.Email.IntegrationType,
			EmailID:         req.Account,
		}
	}
	doc.Handoff = models.NewHandoff(msg, now)

	inserted, err := s.mongo.SaveEmailMetadata(ctx, doc)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("mongo save: %v", err)})
		return
	}

	if !inserted {
		c.JSON(http.StatusConflict, gin.H{
			"message": "duplicate — UID+account already exists",
			"uid":     req.UID,
			"account": req.Account,
		})
		return
	}

	if msg != nil {
		if err := s.publisher.Publish(ctx, msg); err != nil {
			log.Printf("[api] publish failed for mongo_id=%s: %v", doc.MongoID, err)
			c.JSON(http.StatusInternalServerError, gin.H{
				"error":    fmt.Sprintf("publish, it will be sent again: %v", err),
				"mongo_id": doc.MongoID,
			})
			return
		}
	}

	c.JSON(http.StatusCreated, gin.H{
		"message":   "ingested",
		"mongo_id":  doc.MongoID,
		"uid":       req.UID,
		"account":   req.Account,
		"published": msg != nil,
	})
}
