package api

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"

	"github.com/gin-gonic/gin"
)

// maxResultBytes is about what one MongoDB document can hold.
const maxResultBytes = 16 << 20

// Emails does the work for one email (worker.Pool).
type Emails interface {
	Store(ctx context.Context, msg *models.SQSEmailMessage) ([]models.AttachmentInfo, error)
	SendsOn() bool
}

// Records keeps what became of an email (mongostore.Store).
type Records interface {
	SaveResult(ctx context.Context, mongoID, fileGUID string, result []byte, failure string) error
	MarkProcessingFailed(ctx context.Context, mongoID, reason string) error
}

// emailRoutes are the steps of an email's workflow. They have no login: only our Worker can
// reach this container. Each can safely be called again. 4xx = trying again cannot help.
func emailRoutes(group *gin.RouterGroup, emails Emails, records Records) {
	group.POST("/emails/store", func(c *gin.Context) { storeEmail(c, emails) })
	group.POST("/emails/result", func(c *gin.Context) { saveResult(c, records) })
	group.POST("/emails/failed", func(c *gin.Context) { markFailed(c, records) })
}

type storedFile struct {
	ID     string `json:"id"`
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
}

// storeEmail answers when all attachments are stored: { send_on, files }.
func storeEmail(c *gin.Context, emails Emails) {
	var msg models.SQSEmailMessage
	if err := c.ShouldBindJSON(&msg); err != nil || msg.MongoID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "bad_request"})
		return
	}
	infos, err := emails.Store(c.Request.Context(), &msg)
	if err != nil {
		answerError(c, "store", msg.MongoID, err)
		return
	}
	files := make([]storedFile, 0, len(infos))
	for _, i := range infos {
		files = append(files, storedFile{ID: i.FileGUID, Bucket: i.S3Bucket, Key: i.S3Key})
	}
	c.JSON(http.StatusOK, gin.H{"send_on": emails.SendsOn(), "files": files})
}

// saveResult takes { mongo_id, file_id } and either a result or an error.
func saveResult(c *gin.Context, records Records) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxResultBytes)
	var in struct {
		MongoID string          `json:"mongo_id"`
		FileID  string          `json:"file_id"`
		Result  json.RawMessage `json:"result"`
		Error   string          `json:"error"`
	}
	if err := c.ShouldBindJSON(&in); err != nil || in.MongoID == "" || in.FileID == "" || (len(in.Result) == 0) == (in.Error == "") {
		c.JSON(http.StatusBadRequest, gin.H{"error": "bad_request"})
		return
	}
	if err := records.SaveResult(c.Request.Context(), in.MongoID, in.FileID, in.Result, in.Error); err != nil {
		answerError(c, "save result", in.MongoID, err)
		return
	}
	log.Printf("[api] mongo_id=%s file=%s result saved (error=%q)", in.MongoID, in.FileID, in.Error)
	c.Status(http.StatusNoContent)
}

// markFailed takes { mongo_id, reason }.
func markFailed(c *gin.Context, records Records) {
	var in struct {
		MongoID string `json:"mongo_id"`
		Reason  string `json:"reason"`
	}
	if err := c.ShouldBindJSON(&in); err != nil || in.MongoID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "bad_request"})
		return
	}
	if err := records.MarkProcessingFailed(c.Request.Context(), in.MongoID, in.Reason); err != nil {
		answerError(c, "mark failed", in.MongoID, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func answerError(c *gin.Context, what, mongoID string, err error) {
	log.Printf("[api] %s mongo_id=%s: %v", what, mongoID, err)
	switch {
	case errors.Is(err, mongostore.ErrEmailDocumentNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "email_not_found"})
	case errors.Is(err, mongostore.ErrResultInvalid):
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": "bad_result"})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed"})
	}
}
