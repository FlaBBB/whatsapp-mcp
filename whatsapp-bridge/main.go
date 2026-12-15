package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/mdp/qrterminal"

	"bytes"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Message represents a chat message for our client
type Message struct {
	Time      time.Time
	Sender    string
	Content   string
	IsFromMe  bool
	MediaType string
	Filename  string
}

// Database handler for storing message history
type MessageStore struct {
	db *sql.DB
}

// Initialize message store
func NewMessageStore() (*MessageStore, error) {
	// Create directory for database if it doesn't exist
	if err := os.MkdirAll("store", 0755); err != nil {
		return nil, fmt.Errorf("failed to create store directory: %v", err)
	}

	// Open SQLite database for messages
	db, err := sql.Open("sqlite3", "file:store/messages.db?_foreign_keys=on")
	if err != nil {
		return nil, fmt.Errorf("failed to open message database: %v", err)
	}

	// Create tables if they don't exist
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time TIMESTAMP
		);
		
		CREATE TABLE IF NOT EXISTS messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			sender_jid TEXT,
			content TEXT,
			timestamp TIMESTAMP,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT,
			url TEXT,
			direct_path TEXT,
			media_key BLOB,
			file_sha256 BLOB,
			file_enc_sha256 BLOB,
			file_length INTEGER,
			PRIMARY KEY (id, chat_jid),
			FOREIGN KEY (chat_jid) REFERENCES chats(jid)
		);
	`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create tables: %v", err)
	}

	// Databases created before these columns existed are migrated in place.
	for _, col := range [][2]string{
		{"direct_path", "TEXT"},
		{"sender_jid", "TEXT"},
	} {
		if err := ensureColumn(db, "messages", col[0], col[1]); err != nil {
			db.Close()
			return nil, fmt.Errorf("failed to migrate messages table: %v", err)
		}
	}

	return &MessageStore{db: db}, nil
}

// ensureColumn adds a column to an existing table when it is missing (SQLite has no ADD COLUMN IF NOT EXISTS).
func ensureColumn(db *sql.DB, table, column, kind string) error {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var cid, notNull, pk int
		var name, columnType string
		var defaultValue sql.NullString
		if err := rows.Scan(&cid, &name, &columnType, &notNull, &defaultValue, &pk); err != nil {
			return err
		}
		if name == column {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}

	_, err = db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, column, kind))
	return err
}

// Close the database connection
func (store *MessageStore) Close() error {
	return store.db.Close()
}

// Store a chat in the database
func (store *MessageStore) StoreChat(jid, name string, lastMessageTime time.Time) error {
	_, err := store.db.Exec(
		"INSERT OR REPLACE INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
		jid, name, lastMessageTime,
	)
	return err
}

// Store a message in the database
func (store *MessageStore) StoreMessage(id, chatJID, sender, senderJID, content string, timestamp time.Time, isFromMe bool, info MediaInfo) error {
	// Only store if there's actual content or media
	if content == "" && info.Type == "" {
		return nil
	}

	// Upsert instead of replace: history sync re-stores messages that were already received live,
	// and it must not overwrite the stored media metadata (or the filename a file was saved under).
	_, err := store.db.Exec(
		`INSERT INTO messages 
		(id, chat_jid, sender, sender_jid, content, timestamp, is_from_me, media_type, filename, url, direct_path, media_key, file_sha256, file_enc_sha256, file_length) 
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id, chat_jid) DO UPDATE SET
			sender = excluded.sender,
			sender_jid = COALESCE(NULLIF(excluded.sender_jid, ''), messages.sender_jid),
			content = excluded.content,
			timestamp = COALESCE(messages.timestamp, excluded.timestamp),
			is_from_me = excluded.is_from_me,
			media_type = COALESCE(NULLIF(excluded.media_type, ''), messages.media_type),
			filename = CASE WHEN NULLIF(messages.filename, '') IS NOT NULL THEN messages.filename ELSE excluded.filename END,
			url = COALESCE(NULLIF(excluded.url, ''), messages.url),
			direct_path = COALESCE(NULLIF(excluded.direct_path, ''), messages.direct_path),
			media_key = COALESCE(excluded.media_key, messages.media_key),
			file_sha256 = COALESCE(excluded.file_sha256, messages.file_sha256),
			file_enc_sha256 = COALESCE(excluded.file_enc_sha256, messages.file_enc_sha256),
			file_length = COALESCE(NULLIF(excluded.file_length, 0), messages.file_length)`,
		id, chatJID, sender, senderJID, content, timestamp, isFromMe, info.Type, info.Filename, info.URL, info.DirectPath,
		info.MediaKey, info.FileSHA256, info.FileEncSHA256, info.FileLength,
	)
	return err
}

// Get messages from a chat
func (store *MessageStore) GetMessages(chatJID string, limit int) ([]Message, error) {
	rows, err := store.db.Query(
		"SELECT sender, content, timestamp, is_from_me, media_type, filename FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT ?",
		chatJID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var timestamp time.Time
		err := rows.Scan(&msg.Sender, &msg.Content, &timestamp, &msg.IsFromMe, &msg.MediaType, &msg.Filename)
		if err != nil {
			return nil, err
		}
		msg.Time = timestamp
		messages = append(messages, msg)
	}

	return messages, nil
}

// Get all chats
func (store *MessageStore) GetChats() (map[string]time.Time, error) {
	rows, err := store.db.Query("SELECT jid, last_message_time FROM chats ORDER BY last_message_time DESC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	chats := make(map[string]time.Time)
	for rows.Next() {
		var jid string
		var lastMessageTime time.Time
		err := rows.Scan(&jid, &lastMessageTime)
		if err != nil {
			return nil, err
		}
		chats[jid] = lastMessageTime
	}

	return chats, nil
}

// Extract text content from a message
func extractTextContent(msg *waProto.Message) string {
	if msg == nil {
		return ""
	}

	// Try to get text content
	if text := msg.GetConversation(); text != "" {
		return text
	} else if extendedText := msg.GetExtendedTextMessage(); extendedText != nil {
		return extendedText.GetText()
	}

	// For now, we're ignoring non-text messages
	return ""
}

// SendMessageResponse represents the response for the send message API
type SendMessageResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
}

// SendMessageRequest represents the request body for the send message API
type SendMessageRequest struct {
	Recipient string `json:"recipient"`
	Message   string `json:"message"`
	MediaPath string `json:"media_path,omitempty"`
}

// Function to send a WhatsApp message
func sendWhatsAppMessage(client *whatsmeow.Client, recipient string, message string, mediaPath string) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}

	// Create JID for recipient
	var recipientJID types.JID
	var err error

	// Check if recipient is a JID
	isJID := strings.Contains(recipient, "@")

	if isJID {
		// Parse the JID string
		recipientJID, err = types.ParseJID(recipient)
		if err != nil {
			return false, fmt.Sprintf("Error parsing JID: %v", err)
		}
	} else {
		// Create JID from phone number
		recipientJID = types.JID{
			User:   recipient,
			Server: "s.whatsapp.net", // For personal chats
		}
	}

	msg := &waProto.Message{}

	// Check if we have media to send
	if mediaPath != "" {
		// Read media file
		mediaData, err := os.ReadFile(mediaPath)
		if err != nil {
			return false, fmt.Sprintf("Error reading media file: %v", err)
		}

		// Determine media type and mime type based on file extension
		fileExt := strings.ToLower(mediaPath[strings.LastIndex(mediaPath, ".")+1:])
		var mediaType whatsmeow.MediaType
		var mimeType string

		// Handle different media types
		switch fileExt {
		// Image types
		case "jpg", "jpeg":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/jpeg"
		case "png":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/png"
		case "gif":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/gif"
		case "webp":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/webp"

		// Audio types
		case "ogg":
			mediaType = whatsmeow.MediaAudio
			mimeType = "audio/ogg; codecs=opus"

		// Video types
		case "mp4":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/mp4"
		case "avi":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/avi"
		case "mov":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/quicktime"

		// Document types (for any other file type)
		default:
			mediaType = whatsmeow.MediaDocument
			mimeType = "application/octet-stream"
		}

		// Upload media to WhatsApp servers
		resp, err := client.Upload(context.Background(), mediaData, mediaType)
		if err != nil {
			return false, fmt.Sprintf("Error uploading media: %v", err)
		}

		fmt.Println("Media uploaded", resp)

		// Create the appropriate message type based on media type
		switch mediaType {
		case whatsmeow.MediaImage:
			msg.ImageMessage = &waProto.ImageMessage{
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		case whatsmeow.MediaAudio:
			// Handle ogg audio files
			var seconds uint32 = 30 // Default fallback
			var waveform []byte = nil

			// Try to analyze the ogg file
			if strings.Contains(mimeType, "ogg") {
				analyzedSeconds, analyzedWaveform, err := analyzeOggOpus(mediaData)
				if err == nil {
					seconds = analyzedSeconds
					waveform = analyzedWaveform
				} else {
					return false, fmt.Sprintf("Failed to analyze Ogg Opus file: %v", err)
				}
			} else {
				fmt.Printf("Not an Ogg Opus file: %s\n", mimeType)
			}

			msg.AudioMessage = &waProto.AudioMessage{
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
				Seconds:       proto.Uint32(seconds),
				PTT:           proto.Bool(true),
				Waveform:      waveform,
			}
		case whatsmeow.MediaVideo:
			msg.VideoMessage = &waProto.VideoMessage{
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		case whatsmeow.MediaDocument:
			msg.DocumentMessage = &waProto.DocumentMessage{
				Title:         proto.String(mediaPath[strings.LastIndex(mediaPath, "/")+1:]),
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		}
	} else {
		msg.Conversation = proto.String(message)
	}

	// Send message
	_, err = client.SendMessage(context.Background(), recipientJID, msg)

	if err != nil {
		return false, fmt.Sprintf("Error sending message: %v", err)
	}

	return true, fmt.Sprintf("Message sent to %s", recipient)
}

// MediaInfo carries the information needed to fetch an attachment later.
type MediaInfo struct {
	Type       string
	Filename   string
	URL        string
	DirectPath string
	MediaKey   []byte

	FileSHA256    []byte
	FileEncSHA256 []byte
	FileLength    uint64
}

// mediaFilename builds a stable filename from the message time and ID: history sync cannot rename
// a row, and two attachments stored in the same second cannot collide.
func mediaFilename(prefix, extension string, timestamp time.Time, messageID string) string {
	when := timestamp
	if when.IsZero() {
		when = time.Now()
	}

	suffix := ""
	for _, r := range messageID {
		if len(suffix) == 12 {
			break
		}
		if (r >= '0' && r <= '9') || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') {
			suffix += string(r)
		}
	}
	if suffix != "" {
		suffix = "_" + suffix
	}

	return prefix + "_" + when.Format("20060102_150405") + suffix + extension
}

// Extract media info from a message
func extractMediaInfo(msg *waProto.Message, timestamp time.Time, messageID string) MediaInfo {
	if msg == nil {
		return MediaInfo{}
	}

	// Check for image message
	if img := msg.GetImageMessage(); img != nil {
		return MediaInfo{
			Type:          "image",
			Filename:      mediaFilename("image", ".jpg", timestamp, messageID),
			URL:           img.GetURL(),
			DirectPath:    img.GetDirectPath(),
			MediaKey:      img.GetMediaKey(),
			FileSHA256:    img.GetFileSHA256(),
			FileEncSHA256: img.GetFileEncSHA256(),
			FileLength:    img.GetFileLength(),
		}
	}

	// Check for video message
	if vid := msg.GetVideoMessage(); vid != nil {
		return MediaInfo{
			Type:          "video",
			Filename:      mediaFilename("video", ".mp4", timestamp, messageID),
			URL:           vid.GetURL(),
			DirectPath:    vid.GetDirectPath(),
			MediaKey:      vid.GetMediaKey(),
			FileSHA256:    vid.GetFileSHA256(),
			FileEncSHA256: vid.GetFileEncSHA256(),
			FileLength:    vid.GetFileLength(),
		}
	}

	// Check for audio message
	if aud := msg.GetAudioMessage(); aud != nil {
		return MediaInfo{
			Type:          "audio",
			Filename:      mediaFilename("audio", ".ogg", timestamp, messageID),
			URL:           aud.GetURL(),
			DirectPath:    aud.GetDirectPath(),
			MediaKey:      aud.GetMediaKey(),
			FileSHA256:    aud.GetFileSHA256(),
			FileEncSHA256: aud.GetFileEncSHA256(),
			FileLength:    aud.GetFileLength(),
		}
	}

	// Check for document message
	if doc := msg.GetDocumentMessage(); doc != nil {
		filename := doc.GetFileName()
		if filename == "" {
			filename = mediaFilename("document", "", timestamp, messageID)
		}
		return MediaInfo{
			Type:          "document",
			Filename:      filename,
			URL:           doc.GetURL(),
			DirectPath:    doc.GetDirectPath(),
			MediaKey:      doc.GetMediaKey(),
			FileSHA256:    doc.GetFileSHA256(),
			FileEncSHA256: doc.GetFileEncSHA256(),
			FileLength:    doc.GetFileLength(),
		}
	}

	return MediaInfo{}
}

// Handle regular incoming messages with media support
func handleMessage(client *whatsmeow.Client, messageStore *MessageStore, msg *events.Message, logger waLog.Logger) {
	// Save message to database
	chatJID := msg.Info.Chat.String()
	sender := msg.Info.Sender.User

	// Get appropriate chat name (pass nil for conversation since we don't have one for regular messages)
	name := GetChatName(client, messageStore, msg.Info.Chat, chatJID, nil, sender, logger)

	// Update chat in database with the message timestamp (keeps last message time updated)
	err := messageStore.StoreChat(chatJID, name, msg.Info.Timestamp)
	if err != nil {
		logger.Warnf("Failed to store chat: %v", err)
	}

	// Extract text content
	content := extractTextContent(msg.Message)

	// Extract media info
	info := extractMediaInfo(msg.Message, msg.Info.Timestamp, msg.Info.ID)

	// Skip if there's no content and no media
	if content == "" && info.Type == "" {
		return
	}

	// Store message in database
	err = messageStore.StoreMessage(
		msg.Info.ID,
		chatJID,
		sender,
		msg.Info.Sender.String(),
		content,
		msg.Info.Timestamp,
		msg.Info.IsFromMe,
		info,
	)

	if err != nil {
		logger.Warnf("Failed to store message: %v", err)
	} else {
		// Log message reception
		timestamp := msg.Info.Timestamp.Format("2006-01-02 15:04:05")
		direction := "←"
		if msg.Info.IsFromMe {
			direction = "→"
		}

		// Log based on message type
		if info.Type != "" {
			fmt.Printf("[%s] %s %s: [%s: %s] %s\n", timestamp, direction, sender, info.Type, info.Filename, content)
		} else if content != "" {
			fmt.Printf("[%s] %s %s: %s\n", timestamp, direction, sender, content)
		}

		if autoDownloadMedia && info.Type != "" {
			go func(messageID, chatID string) {
				success, _, filename, path, err := downloadMedia(context.Background(), client, messageStore, messageID, chatID, true)
				if success {
					fmt.Printf("Auto-downloaded media to %s\n", path)
				} else {
					fmt.Printf("Auto-download failed for %s (%s): %v\n", messageID, filename, err)
				}
			}(msg.Info.ID, chatJID)
		}
	}
}

// DownloadMediaRequest represents the request body for the download media API
type DownloadMediaRequest struct {
	MessageID string `json:"message_id"`
	ChatJID   string `json:"chat_jid"`
	// RequestRetry asks the sending phone to re-upload the media when WhatsApp reports it as
	// expired; it only happens when this flag is set.
	RequestRetry bool `json:"request_retry,omitempty"`
}

// DownloadMediaResponse represents the response for the download media API
type DownloadMediaResponse struct {
	Success  bool   `json:"success"`
	Message  string `json:"message"`
	Filename string `json:"filename,omitempty"`
	Path     string `json:"path,omitempty"`
}

// FindChatJID returns the chat a stored message belongs to, or sql.ErrNoRows.
func (store *MessageStore) FindChatJID(id string) (string, error) {
	var chatJID string
	err := store.db.QueryRow("SELECT chat_jid FROM messages WHERE id = ? LIMIT 1", id).Scan(&chatJID)
	return chatJID, err
}

// SetDirectPath stores a refreshed direct path, e.g. one received from a media retry notification.
func (store *MessageStore) SetDirectPath(id, chatJID, directPath string) error {
	_, err := store.db.Exec(
		"UPDATE messages SET direct_path = ? WHERE id = ? AND chat_jid = ?",
		directPath, id, chatJID,
	)
	return err
}

// MediaRetryTarget is the message metadata whatsmeow needs to ask for a re-upload.
type MediaRetryTarget struct {
	MessageID types.MessageID
	Chat      types.JID
	Sender    types.JID
	IsFromMe  bool
	MediaKey  []byte
	// SenderGuessed is set when the stored row had no sender_jid, so Sender's server was derived
	// from the chat and its user part may be a LID.
	SenderGuessed bool
}

// GetMediaRetryTarget loads the metadata of a message for a media retry receipt.
func (store *MessageStore) GetMediaRetryTarget(id, chatJID string) (MediaRetryTarget, error) {
	var target MediaRetryTarget
	var senderJID, sender string
	var isFromMe bool
	var mediaKey []byte
	var storedSenderJID bool

	err := store.db.QueryRow(
		`SELECT COALESCE(sender_jid, ''), COALESCE(sender, ''), COALESCE(is_from_me, 0), media_key
		FROM messages WHERE id = ? AND chat_jid = ?`,
		id, chatJID,
	).Scan(&senderJID, &sender, &isFromMe, &mediaKey)
	if err != nil {
		return target, err
	}

	chat, err := types.ParseJID(chatJID)
	if err != nil {
		return target, fmt.Errorf("invalid chat jid %q: %v", chatJID, err)
	}

	// Rows written before sender_jid existed only carry the user part.
	storedSenderJID = senderJID != ""
	if !storedSenderJID {
		senderJID = sender
	}

	target = MediaRetryTarget{
		MessageID:     types.MessageID(id),
		Chat:          chat,
		Sender:        normalizeSenderJID(senderJID, chat),
		IsFromMe:      isFromMe,
		MediaKey:      mediaKey,
		SenderGuessed: !storedSenderJID && senderJID != "",
	}
	return target, nil
}

// normalizeChatJID parses a stored chat JID, falling back to a user JID so a bad row cannot abort
// history sync.
func normalizeChatJID(raw string) types.JID {
	if jid, err := types.ParseJID(raw); err == nil && jid.Server != "" {
		return jid
	}
	return types.NewJID(raw, types.DefaultUserServer)
}

// normalizeSenderJID turns a stored sender (full JID or bare user part) into a usable JID.
// A bare user part belongs to the chat's server: in a LID chat (…@lid) the sender is a LID, and
// addressing it as …@s.whatsapp.net sends the receipt to a device that does not exist.
func normalizeSenderJID(raw string, chat types.JID) types.JID {
	if jid, err := types.ParseJID(raw); err == nil && jid.User != "" && jid.Server != "" {
		return jid
	}
	server := chat.Server
	if server == "" || server == types.GroupServer {
		server = types.DefaultUserServer
	}
	return types.NewJID(raw, server)
}

// Get media info from the database
func (store *MessageStore) GetMediaInfo(id, chatJID string) (MediaInfo, error) {
	var info MediaInfo

	// Columns are nullable: rows written before direct_path existed scan as NULL.
	err := store.db.QueryRow(
		`SELECT COALESCE(media_type, ''), COALESCE(filename, ''), COALESCE(url, ''), COALESCE(direct_path, ''),
			media_key, file_sha256, file_enc_sha256, COALESCE(file_length, 0)
		FROM messages WHERE id = ? AND chat_jid = ?`,
		id, chatJID,
	).Scan(&info.Type, &info.Filename, &info.URL, &info.DirectPath, &info.MediaKey, &info.FileSHA256, &info.FileEncSHA256, &info.FileLength)

	return info, err
}

// MediaDownloader implements the whatsmeow.DownloadableMessage interface
type MediaDownloader struct {
	URL           string
	DirectPath    string
	MediaKey      []byte
	FileLength    uint64
	FileSHA256    []byte
	FileEncSHA256 []byte
	MediaType     whatsmeow.MediaType
}

// GetDirectPath implements the DownloadableMessage interface
func (d *MediaDownloader) GetDirectPath() string {
	return d.DirectPath
}

// GetURL implements the DownloadableMessage interface
func (d *MediaDownloader) GetURL() string {
	return d.URL
}

// GetMediaKey implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaKey() []byte {
	return d.MediaKey
}

// GetFileLength implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileLength() uint64 {
	return d.FileLength
}

// GetFileSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileSHA256() []byte {
	return d.FileSHA256
}

// GetFileEncSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileEncSHA256() []byte {
	return d.FileEncSHA256
}

// GetMediaType implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaType() whatsmeow.MediaType {
	return d.MediaType
}

// Errors returned by downloadMedia, so the REST layer can answer with a meaningful status code.
var (
	errMessageNotFound  = errors.New("message not found")
	errNotMediaMessage  = errors.New("not a media message")
	errIncompleteMedia  = errors.New("incomplete media information")
	errUnsupportedMedia = errors.New("unsupported media type")
	errMediaExpired     = errors.New("media is no longer available from WhatsApp")
)

// isExpiredMediaError reports whether WhatsApp no longer serves the media (403/404/410).
func isExpiredMediaError(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410)
}

// autoDownloadMedia fetches attachments as they arrive (opt-in with AUTO_DOWNLOAD_MEDIA=1) instead
// of waiting for an explicit download_media call, which may come after the CDN entry expired.
var autoDownloadMedia = func() bool {
	switch strings.ToLower(os.Getenv("AUTO_DOWNLOAD_MEDIA")) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}()

// offlinePreviewed counts what the server said it would replay after a disconnect, so a short
// replay can be reported instead of silently losing messages.
var offlinePreviewed atomic.Int64

// mediaRetryWait bounds how long a download waits for the sender's phone to re-upload the media.
const mediaRetryWait = 20 * time.Second

// mediaRetryWaiters routes *events.MediaRetry notifications to the download that asked for one.
var mediaRetryWaiters sync.Map

// notifyMediaRetry hands a re-upload notification to the waiting download, if any.
func notifyMediaRetry(evt *events.MediaRetry) {
	ch, ok := mediaRetryWaiters.Load(evt.MessageID)
	if !ok {
		return
	}
	select {
	case ch.(chan *events.MediaRetry) <- evt:
	default:
	}
}

// resolvePN maps a LID to the phone-number JID, returning jid unchanged when no mapping exists.
func resolvePN(ctx context.Context, client *whatsmeow.Client, jid types.JID) types.JID {
	pn, err := client.Store.LIDs.GetPNForLID(ctx, jid)
	if err != nil || pn.IsEmpty() {
		fmt.Printf("No phone-number mapping for %s, the retry receipt may be ignored: %v\n", jid, err)
		return jid
	}
	return pn
}

// requestMediaRetry asks the sending device to re-upload the media and returns the refreshed
// direct path carried by the notification.
func requestMediaRetry(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, messageID, chatJID string) (string, error) {
	target, err := messageStore.GetMediaRetryTarget(messageID, chatJID)
	if err != nil {
		return "", fmt.Errorf("failed to load message for media retry: %v", err)
	}
	if len(target.MediaKey) == 0 {
		return "", errors.New("message has no media key, cannot request a re-upload")
	}

	events := make(chan *events.MediaRetry, 1)
	mediaRetryWaiters.Store(target.MessageID, events)
	defer mediaRetryWaiters.Delete(target.MessageID)

	// WhatsApp only routes a retry receipt addressed with a phone-number JID: an @lid-addressed
	// rmr is accepted by the server and then silently dropped, so the phone never re-uploads.
	// Measured on a live bridge: @lid times out after 20s, the PN answers in under 300ms.
	chat, sender := target.Chat, target.Sender
	if chat.Server == types.HiddenUserServer {
		chat = resolvePN(ctx, client, chat)
	}
	switch {
	case sender.Server == types.HiddenUserServer:
		sender = resolvePN(ctx, client, sender)
	case target.SenderGuessed:
		// The row never stored a full sender JID, so the user part may be a LID that was guessed
		// onto s.whatsapp.net. Look it up as a LID; an unregistered number keeps its value.
		sender = resolvePN(ctx, client, types.NewJID(sender.User, types.HiddenUserServer))
	}

	fmt.Printf("Requesting media re-upload: chat=%s (was %s) sender=%s from_me=%v\n",
		chat, target.Chat, sender, target.IsFromMe)

	messageInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     chat,
			Sender:   sender,
			IsFromMe: target.IsFromMe,
			IsGroup:  target.Chat.Server == types.GroupServer,
		},
		ID: target.MessageID,
	}
	if err := client.SendMediaRetryReceipt(ctx, messageInfo, target.MediaKey); err != nil {
		return "", fmt.Errorf("failed to request media re-upload: %v", err)
	}

	retryCtx, cancel := context.WithTimeout(ctx, mediaRetryWait)
	defer cancel()

	select {
	case evt := <-events:
		notification, err := whatsmeow.DecryptMediaRetryNotification(evt, target.MediaKey)
		if err != nil {
			return "", fmt.Errorf("failed to decrypt media retry notification: %v", err)
		}
		if notification.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS {
			return "", fmt.Errorf("the sending device could not re-upload the media (result %s)", notification.GetResult())
		}
		if notification.GetDirectPath() == "" {
			return "", errors.New("media retry notification carried no direct path")
		}
		return notification.GetDirectPath(), nil
	case <-retryCtx.Done():
		return "", fmt.Errorf("timed out after %s waiting for the media re-upload (the sending phone may be offline)", mediaRetryWait)
	}
}

// downloadErrorStatus maps a download failure to the HTTP status the REST layer reports.
func downloadErrorStatus(err error) int {
	switch {
	case errors.Is(err, errMediaExpired):
		return http.StatusGone
	case errors.Is(err, errMessageNotFound):
		return http.StatusNotFound
	case errors.Is(err, errNotMediaMessage), errors.Is(err, errIncompleteMedia), errors.Is(err, errUnsupportedMedia):
		return http.StatusUnprocessableEntity
	default:
		return http.StatusInternalServerError
	}
}

// Function to download media from a message
func downloadMedia(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, messageID, chatJID string, allowRetry bool) (bool, string, string, string, error) {
	// WhatsApp message IDs are unique, so the chat is optional: resolve it when the caller did
	// not pass one, and point at the right chat when the caller passed the wrong one.
	if chatJID == "" {
		resolved, lookupErr := messageStore.FindChatJID(messageID)
		if lookupErr != nil {
			return false, "", "", "", fmt.Errorf("%w: no stored message with id %s", errMessageNotFound, messageID)
		}
		chatJID = resolved
	}

	// Get media info from the database
	info, err := messageStore.GetMediaInfo(messageID, chatJID)
	if err != nil {
		if other, lookupErr := messageStore.FindChatJID(messageID); lookupErr == nil && other != chatJID {
			return false, "", "", "", fmt.Errorf("%w: message %s is in chat %s, not in %s", errMessageNotFound, messageID, other, chatJID)
		}
		return false, "", "", "", fmt.Errorf("%w: message %s not found in chat %s", errMessageNotFound, messageID, chatJID)
	}

	// Check if this is a media message
	if info.Type == "" {
		return false, "", "", "", errNotMediaMessage
	}

	// Create directory for the chat if it doesn't exist
	chatDir := fmt.Sprintf("store/%s", strings.ReplaceAll(chatJID, ":", "_"))
	if err := os.MkdirAll(chatDir, 0755); err != nil {
		return false, "", "", "", fmt.Errorf("failed to create chat directory: %v", err)
	}

	// Generate a local path for the file
	localPath := filepath.Join(chatDir, info.Filename)

	// Get absolute path
	absPath, err := filepath.Abs(localPath)
	if err != nil {
		return false, "", "", "", fmt.Errorf("failed to get absolute path: %v", err)
	}

	// Check if file already exists
	if _, err := os.Stat(localPath); err == nil {
		// File exists, return it
		return true, info.Type, info.Filename, absPath, nil
	}

	// If we don't have all the media info we need, we can't download
	if len(info.MediaKey) == 0 || len(info.FileSHA256) == 0 || len(info.FileEncSHA256) == 0 || info.FileLength == 0 {
		return false, "", "", "", errIncompleteMedia
	}

	// The protobuf direct path already carries the signed CDN query string. Rows written before
	// direct_path existed only have the URL, so derive it from there without dropping the query.
	directPath := info.DirectPath
	if directPath == "" {
		directPath = extractDirectPathFromURL(info.URL)
	}
	if directPath == "" {
		return false, "", "", "", errIncompleteMedia
	}

	fmt.Printf("Attempting to download media for message %s in chat %s...\n", messageID, chatJID)

	// Create a downloader that implements DownloadableMessage
	var waMediaType whatsmeow.MediaType
	switch info.Type {
	case "image":
		waMediaType = whatsmeow.MediaImage
	case "video":
		waMediaType = whatsmeow.MediaVideo
	case "audio":
		waMediaType = whatsmeow.MediaAudio
	case "document":
		waMediaType = whatsmeow.MediaDocument
	default:
		return false, "", "", "", fmt.Errorf("%w: %s", errUnsupportedMedia, info.Type)
	}

	downloader := &MediaDownloader{
		URL:           info.URL,
		DirectPath:    directPath,
		MediaKey:      info.MediaKey,
		FileLength:    info.FileLength,
		FileSHA256:    info.FileSHA256,
		FileEncSHA256: info.FileEncSHA256,
		MediaType:     waMediaType,
	}

	// Download the media using whatsmeow client
	mediaData, err := client.Download(ctx, downloader)
	if err != nil && allowRetry && isExpiredMediaError(err) {
		fmt.Printf("Media expired (403/404/410), asking the sending device to re-upload it...\n")
		refreshedPath, retryErr := requestMediaRetry(ctx, client, messageStore, messageID, chatJID)
		if retryErr != nil {
			fmt.Printf("Media retry failed: %v\n", retryErr)
		} else {
			if storeErr := messageStore.SetDirectPath(messageID, chatJID, refreshedPath); storeErr != nil {
				fmt.Printf("Failed to persist refreshed direct path: %v\n", storeErr)
			}
			downloader.DirectPath = refreshedPath
			mediaData, err = client.Download(ctx, downloader)
		}
	}
	if err != nil {
		if isExpiredMediaError(err) {
			return false, "", "", "", fmt.Errorf("%w: %v", errMediaExpired, err)
		}
		return false, "", "", "", fmt.Errorf("failed to download media: %v", err)
	}

	// Save the downloaded media to file
	if err := os.WriteFile(localPath, mediaData, 0644); err != nil {
		return false, "", "", "", fmt.Errorf("failed to save media file: %v", err)
	}

	fmt.Printf("Successfully downloaded %s media to %s (%d bytes)\n", info.Type, absPath, len(mediaData))
	return true, info.Type, info.Filename, absPath, nil
}

// writeJSON writes a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

// Extract the direct path from a WhatsApp media URL.
//
// The direct path is the URL path *and* its query string: WhatsApp's media CDN signs the request
// with those parameters (ccb, oh, oe, …), and whatsmeow appends "&hash=…&mms-type=…" to whatever
// is returned here. Dropping the query makes every download fail with HTTP 403.
// Example URL: https://mmg.whatsapp.net/v/t62.7118-24/..._n.enc?ccb=11-4&oh=...&oe=...
func extractDirectPathFromURL(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil || !strings.HasPrefix(parsed.Path, "/") {
		return ""
	}
	if parsed.RawQuery == "" {
		return parsed.Path
	}
	return parsed.Path + "?" + parsed.RawQuery
}

// Start a REST API server to expose the WhatsApp client functionality
func startRESTServer(client *whatsmeow.Client, messageStore *MessageStore, port int) {
	// Handler for sending messages
	http.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse the request body
		var req SendMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		// Validate request
		if req.Recipient == "" {
			http.Error(w, "Recipient is required", http.StatusBadRequest)
			return
		}

		if req.Message == "" && req.MediaPath == "" {
			http.Error(w, "Message or media path is required", http.StatusBadRequest)
			return
		}

		fmt.Println("Received request to send message", req.Message, req.MediaPath)

		// Send the message
		success, message := sendWhatsAppMessage(client, req.Recipient, req.Message, req.MediaPath)
		fmt.Println("Message sent", success, message)
		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Set appropriate status code
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}

		// Send response
		json.NewEncoder(w).Encode(SendMessageResponse{
			Success: success,
			Message: message,
		})
	})

	// Handler for downloading media
	http.HandleFunc("/api/download", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, DownloadMediaResponse{
				Success: false,
				Message: "method not allowed",
			})
			return
		}

		// Parse the request body
		var req DownloadMediaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, DownloadMediaResponse{
				Success: false,
				Message: "invalid request format: " + err.Error(),
			})
			return
		}

		// Validate request. chat_jid is optional: the bridge resolves it from the message ID.
		if req.MessageID == "" {
			writeJSON(w, http.StatusBadRequest, DownloadMediaResponse{
				Success: false,
				Message: "message_id is required",
			})
			return
		}

		// Download the media, cancelling the CDN fetch when the client goes away
		success, mediaType, filename, path, err := downloadMedia(r.Context(), client, messageStore, req.MessageID, req.ChatJID, req.RequestRetry)

		// Handle download result
		if !success || err != nil {
			errMsg := "unknown error"
			if err != nil {
				errMsg = err.Error()
			}

			writeJSON(w, downloadErrorStatus(err), DownloadMediaResponse{
				Success: false,
				Message: errMsg,
			})
			return
		}

		// Send successful response
		writeJSON(w, http.StatusOK, DownloadMediaResponse{
			Success:  true,
			Message:  fmt.Sprintf("Successfully downloaded %s media", mediaType),
			Filename: filename,
			Path:     path,
		})
	})

	// Handler for requesting an on-demand history sync (backfill for one chat)
	http.HandleFunc("/api/sync", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, SendMessageResponse{Success: false, Message: "method not allowed"})
			return
		}

		var req struct {
			ChatJID string `json:"chat_jid"`
			Count   int    `json:"count"`
		}
		// An empty body is allowed: the most recent chat is used as the default.
		_ = json.NewDecoder(r.Body).Decode(&req)

		if req.Count <= 0 || req.Count > 200 {
			req.Count = 50
		}

		if req.ChatJID == "" {
			latest, err := messageStore.GetLatestChatJID()
			if err != nil {
				writeJSON(w, http.StatusBadRequest, SendMessageResponse{
					Success: false,
					Message: "chat_jid is required: no chat with stored messages yet",
				})
				return
			}
			req.ChatJID = latest
		}

		if err := requestHistorySync(r.Context(), client, messageStore, req.ChatJID, req.Count); err != nil {
			writeJSON(w, http.StatusBadGateway, SendMessageResponse{Success: false, Message: err.Error()})
			return
		}

		writeJSON(w, http.StatusOK, SendMessageResponse{
			Success: true,
			Message: fmt.Sprintf("history sync requested for %s (%d messages)", req.ChatJID, req.Count),
		})
	})

	// Start the server
	serverAddr := fmt.Sprintf(":%d", port)
	fmt.Printf("Starting REST API server on %s...\n", serverAddr)

	// Run server in a goroutine so it doesn't block. The write deadline covers a media
	// download; without it a stalled client or CDN fetch holds a goroutine forever.
	server := &http.Server{
		Addr:              serverAddr,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      5 * time.Minute,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if err := server.ListenAndServe(); err != nil {
			fmt.Printf("REST API server error: %v\n", err)
		}
	}()
}

func main() {
	// Set up logger
	logger := waLog.Stdout("Client", "INFO", true)
	logger.Infof("Starting WhatsApp client...")

	// Create database connection for storing session data
	dbLog := waLog.Stdout("Database", "INFO", true)

	// Create directory for database if it doesn't exist
	if err := os.MkdirAll("store", 0755); err != nil {
		logger.Errorf("Failed to create store directory: %v", err)
		return
	}

	container, err := sqlstore.New(context.Background(), "sqlite3", "file:store/whatsapp.db?_foreign_keys=on", dbLog)
	if err != nil {
		logger.Errorf("Failed to connect to database: %v", err)
		return
	}

	// Get device store - This contains session information
	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		if err == sql.ErrNoRows {
			// No device exists, create one
			deviceStore = container.NewDevice()
			logger.Infof("Created new device")
		} else {
			logger.Errorf("Failed to get device: %v", err)
			return
		}
	}

	// Create client instance
	client := whatsmeow.NewClient(deviceStore, logger)
	if client == nil {
		logger.Errorf("Failed to create WhatsApp client")
		return
	}

	// Initialize message store
	messageStore, err := NewMessageStore()
	if err != nil {
		logger.Errorf("Failed to initialize message store: %v", err)
		return
	}
	defer messageStore.Close()

	// Setup event handling for messages and history sync
	client.AddEventHandler(func(evt interface{}) {
		switch v := evt.(type) {
		case *events.Message:
			// Process regular messages
			handleMessage(client, messageStore, v, logger)

		case *events.HistorySync:
			// Process history sync events
			handleHistorySync(client, messageStore, v, logger)

		case *events.MediaRetry:
			// Hand re-upload notifications to the download waiting for one
			fmt.Printf("Media retry notification received for %s\n", v.MessageID)
			notifyMediaRetry(v)

		case *events.OfflineSyncPreview:
			// The server is about to replay what was missed while this process was not running.
			offlinePreviewed.Store(int64(v.Total))
			fmt.Printf("Offline sync: server queued %d missed events (%d messages, %d receipts)\n",
				v.Total, v.Messages, v.Receipts)

		case *events.OfflineSyncCompleted:
			previewed := offlinePreviewed.Swap(0)
			fmt.Printf("Offline sync finished: replayed %d missed events\n", v.Count)
			if int64(v.Count) < previewed {
				fmt.Printf("WARNING: %d missed events were queued but only %d were replayed; "+
					"POST /api/sync to request a catch-up history sync\n", previewed, v.Count)
			}

		case *events.Connected:
			logger.Infof("Connected to WhatsApp")

		case *events.LoggedOut:
			logger.Warnf("Device logged out, please scan QR code to log in again")
		}
	})

	// Create channel to track connection success
	connected := make(chan bool, 1)

	// Connect to WhatsApp
	if client.Store.ID == nil {
		// No ID stored, this is a new client, need to pair with phone
		qrChan, _ := client.GetQRChannel(context.Background())
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}

		// Print QR code for pairing with phone
		for evt := range qrChan {
			if evt.Event == "code" {
				fmt.Println("\nScan this QR code with your WhatsApp app:")
				qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stdout)
			} else if evt.Event == "success" {
				connected <- true
				break
			}
		}

		// Wait for connection
		select {
		case <-connected:
			fmt.Println("\nSuccessfully connected and authenticated!")
		case <-time.After(3 * time.Minute):
			logger.Errorf("Timeout waiting for QR code scan")
			return
		}
	} else {
		// Already logged in, just connect
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}
		connected <- true
	}

	// Wait a moment for connection to stabilize
	time.Sleep(2 * time.Second)

	if !client.IsConnected() {
		logger.Errorf("Failed to establish stable connection")
		return
	}

	fmt.Println("\n✓ Connected to WhatsApp!")

	// Start REST API server
	startRESTServer(client, messageStore, 8080)

	// Create a channel to keep the main goroutine alive
	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("REST server is running. Press Ctrl+C to disconnect and exit.")

	// Wait for termination signal
	<-exitChan

	fmt.Println("Disconnecting...")
	// Disconnect client
	client.Disconnect()
}

// GetChatName determines the appropriate name for a chat based on JID and other info
func GetChatName(client *whatsmeow.Client, messageStore *MessageStore, jid types.JID, chatJID string, conversation interface{}, sender string, logger waLog.Logger) string {
	// First, check if chat already exists in database with a name
	var existingName string
	err := messageStore.db.QueryRow("SELECT name FROM chats WHERE jid = ?", chatJID).Scan(&existingName)
	if err == nil && existingName != "" {
		// Chat exists with a name, use that
		logger.Infof("Using existing chat name for %s: %s", chatJID, existingName)
		return existingName
	}

	// Need to determine chat name
	var name string

	if jid.Server == "g.us" {
		// This is a group chat
		logger.Infof("Getting name for group: %s", chatJID)

		// Use conversation data if provided (from history sync)
		if conversation != nil {
			// Extract name from conversation if available
			// This uses type assertions to handle different possible types
			var displayName, convName *string
			// Try to extract the fields we care about regardless of the exact type
			v := reflect.ValueOf(conversation)
			if v.Kind() == reflect.Ptr && !v.IsNil() {
				v = v.Elem()

				// Try to find DisplayName field
				if displayNameField := v.FieldByName("DisplayName"); displayNameField.IsValid() && displayNameField.Kind() == reflect.Ptr && !displayNameField.IsNil() {
					dn := displayNameField.Elem().String()
					displayName = &dn
				}

				// Try to find Name field
				if nameField := v.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.Ptr && !nameField.IsNil() {
					n := nameField.Elem().String()
					convName = &n
				}
			}

			// Use the name we found
			if displayName != nil && *displayName != "" {
				name = *displayName
			} else if convName != nil && *convName != "" {
				name = *convName
			}
		}

		// If we didn't get a name, try group info
		if name == "" {
			groupInfo, err := client.GetGroupInfo(context.Background(), jid)
			if err == nil && groupInfo.Name != "" {
				name = groupInfo.Name
			} else {
				// Fallback name for groups
				name = fmt.Sprintf("Group %s", jid.User)
			}
		}

		logger.Infof("Using group name: %s", name)
	} else {
		// This is an individual contact
		logger.Infof("Getting name for contact: %s", chatJID)

		// Just use contact info (full name)
		contact, err := client.Store.Contacts.GetContact(context.Background(), jid)
		if err == nil && contact.FullName != "" {
			name = contact.FullName
		} else if sender != "" {
			// Fallback to sender
			name = sender
		} else {
			// Last fallback to JID
			name = jid.User
		}

		logger.Infof("Using contact name: %s", name)
	}

	return name
}

// Handle history sync events
func handleHistorySync(client *whatsmeow.Client, messageStore *MessageStore, historySync *events.HistorySync, logger waLog.Logger) {
	fmt.Printf("Received history sync event with %d conversations\n", len(historySync.Data.Conversations))

	syncedCount := 0
	for _, conversation := range historySync.Data.Conversations {
		// Parse JID from the conversation
		if conversation.ID == nil {
			continue
		}

		chatJID := *conversation.ID

		// Try to parse the JID
		jid, err := types.ParseJID(chatJID)
		if err != nil {
			logger.Warnf("Failed to parse JID %s: %v", chatJID, err)
			continue
		}

		// Get appropriate chat name by passing the history sync conversation directly
		name := GetChatName(client, messageStore, jid, chatJID, conversation, "", logger)

		// Process messages
		messages := conversation.Messages
		if len(messages) > 0 {
			// Update chat with latest message timestamp
			latestMsg := messages[0]
			if latestMsg == nil || latestMsg.Message == nil {
				continue
			}

			// Get timestamp from message info
			timestamp := time.Time{}
			if ts := latestMsg.Message.GetMessageTimestamp(); ts != 0 {
				timestamp = time.Unix(int64(ts), 0)
			} else {
				continue
			}

			messageStore.StoreChat(chatJID, name, timestamp)

			// Store messages
			for _, msg := range messages {
				if msg == nil || msg.Message == nil {
					continue
				}

				// Extract text content
				var content string
				if msg.Message.Message != nil {
					if conv := msg.Message.Message.GetConversation(); conv != "" {
						content = conv
					} else if ext := msg.Message.Message.GetExtendedTextMessage(); ext != nil {
						content = ext.GetText()
					}
				}

				// Store message
				msgID := ""
				if msg.Message.Key != nil && msg.Message.Key.ID != nil {
					msgID = *msg.Message.Key.ID
				}

				// Get message timestamp
				timestamp := time.Time{}
				if ts := msg.Message.GetMessageTimestamp(); ts != 0 {
					timestamp = time.Unix(int64(ts), 0)
				} else {
					continue
				}

				// Extract media info
				info := MediaInfo{}
				if msg.Message.Message != nil {
					info = extractMediaInfo(msg.Message.Message, timestamp, msgID)
				}

				// Log the message content for debugging
				logger.Infof("Message content: %v, Media Type: %v", content, info.Type)

				// Skip messages with no content and no media
				if content == "" && info.Type == "" {
					continue
				}

				// Determine sender
				var sender string
				isFromMe := false
				if msg.Message.Key != nil {
					if msg.Message.Key.FromMe != nil {
						isFromMe = *msg.Message.Key.FromMe
					}
					if !isFromMe && msg.Message.Key.Participant != nil && *msg.Message.Key.Participant != "" {
						sender = *msg.Message.Key.Participant
					} else if isFromMe {
						sender = client.Store.ID.User
					} else {
						sender = jid.User
					}
				} else {
					sender = jid.User
				}

				err = messageStore.StoreMessage(
					msgID,
					chatJID,
					sender,
					normalizeSenderJID(sender, normalizeChatJID(chatJID)).String(),
					content,
					timestamp,
					isFromMe,
					info,
				)
				if err != nil {
					logger.Warnf("Failed to store history message: %v", err)
				} else {
					syncedCount++
					// Log successful message storage
					if info.Type != "" {
						logger.Infof("Stored message: [%s] %s -> %s: [%s: %s] %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, info.Type, info.Filename, content)
					} else {
						logger.Infof("Stored message: [%s] %s -> %s: %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, content)
					}
				}
			}
		}
	}

	fmt.Printf("History sync complete. Stored %d messages.\n", syncedCount)
}

// requestHistorySync asks the primary device for `count` messages older than the oldest message
// stored for chatJID. The response arrives as *events.HistorySync with type ON_DEMAND and is stored
// by handleHistorySync.
//
// whatsmeow anchors an on-demand sync on a known message, so this backfills older history: messages
// newer than the newest stored one are replayed by WhatsApp's offline queue (see the
// OfflineSyncPreview/Completed logging below), not by this request.
func requestHistorySync(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, chatJID string, count int) error {
	if client == nil {
		return errors.New("client is not initialized")
	}
	if !client.IsConnected() {
		return errors.New("client is not connected")
	}
	if client.Store.ID == nil {
		return errors.New("client is not logged in")
	}
	if count <= 0 {
		count = 50 // whatsmeow's recommended batch size
	}

	anchor, err := messageStore.GetOldestMessage(chatJID)
	if err != nil {
		return fmt.Errorf("no stored message to anchor a history sync in chat %s: %v", chatJID, err)
	}

	historyMsg := client.BuildHistorySyncRequest(&types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     anchor.Chat,
			IsFromMe: anchor.IsFromMe,
			IsGroup:  anchor.Chat.Server == types.GroupServer,
		},
		ID:        anchor.MessageID,
		Timestamp: anchor.Timestamp,
	}, count)
	if historyMsg == nil {
		return errors.New("failed to build history sync request")
	}

	// The request is a peer message, not a chat message: sending it anywhere else silently does
	// nothing, which is why the previous SendMessage-to-status implementation was dead code.
	if _, err := client.SendPeerMessage(ctx, historyMsg); err != nil {
		return fmt.Errorf("failed to send history sync request: %v", err)
	}
	return nil
}

// syncAnchor is the oldest stored message of a chat: the point an on-demand sync backfills from.
type syncAnchor struct {
	Chat      types.JID
	MessageID types.MessageID
	IsFromMe  bool
	Timestamp time.Time
}

// GetOldestMessage returns the oldest stored message of a chat.
func (store *MessageStore) GetOldestMessage(chatJID string) (syncAnchor, error) {
	var anchor syncAnchor
	var id string
	var isFromMe bool
	var timestamp time.Time

	err := store.db.QueryRow(
		`SELECT id, COALESCE(is_from_me, 0), timestamp FROM messages
		WHERE chat_jid = ? AND id != '' ORDER BY timestamp ASC LIMIT 1`,
		chatJID,
	).Scan(&id, &isFromMe, &timestamp)
	if err != nil {
		return anchor, err
	}

	chat, err := types.ParseJID(chatJID)
	if err != nil {
		return anchor, fmt.Errorf("invalid chat jid %q: %v", chatJID, err)
	}

	anchor = syncAnchor{Chat: chat, MessageID: types.MessageID(id), IsFromMe: isFromMe, Timestamp: timestamp}
	return anchor, nil
}

// GetLatestChatJID returns the most recently active chat.
func (store *MessageStore) GetLatestChatJID() (string, error) {
	var jid string
	err := store.db.QueryRow("SELECT jid FROM chats ORDER BY last_message_time DESC LIMIT 1").Scan(&jid)
	return jid, err
}

// analyzeOggOpus tries to extract duration and generate a simple waveform from an Ogg Opus file
func analyzeOggOpus(data []byte) (duration uint32, waveform []byte, err error) {
	// Try to detect if this is a valid Ogg file by checking for the "OggS" signature
	// at the beginning of the file
	if len(data) < 4 || string(data[0:4]) != "OggS" {
		return 0, nil, fmt.Errorf("not a valid Ogg file (missing OggS signature)")
	}

	// Parse Ogg pages to find the last page with a valid granule position
	var lastGranule uint64
	var sampleRate uint32 = 48000 // Default Opus sample rate
	var preSkip uint16 = 0
	var foundOpusHead bool

	// Scan through the file looking for Ogg pages
	for i := 0; i < len(data); {
		// Check if we have enough data to read Ogg page header
		if i+27 >= len(data) {
			break
		}

		// Verify Ogg page signature
		if string(data[i:i+4]) != "OggS" {
			// Skip until next potential page
			i++
			continue
		}

		// Extract header fields
		granulePos := binary.LittleEndian.Uint64(data[i+6 : i+14])
		pageSeqNum := binary.LittleEndian.Uint32(data[i+18 : i+22])
		numSegments := int(data[i+26])

		// Extract segment table
		if i+27+numSegments >= len(data) {
			break
		}
		segmentTable := data[i+27 : i+27+numSegments]

		// Calculate page size
		pageSize := 27 + numSegments
		for _, segLen := range segmentTable {
			pageSize += int(segLen)
		}

		// Check if we're looking at an OpusHead packet (should be in first few pages)
		if !foundOpusHead && pageSeqNum <= 1 {
			// Look for "OpusHead" marker in this page
			pageData := data[i : i+pageSize]
			headPos := bytes.Index(pageData, []byte("OpusHead"))
			if headPos >= 0 && headPos+12 < len(pageData) {
				// Found OpusHead, extract sample rate and pre-skip
				// OpusHead format: Magic(8) + Version(1) + Channels(1) + PreSkip(2) + SampleRate(4) + ...
				headPos += 8 // Skip "OpusHead" marker
				// PreSkip is 2 bytes at offset 10
				if headPos+12 <= len(pageData) {
					preSkip = binary.LittleEndian.Uint16(pageData[headPos+10 : headPos+12])
					sampleRate = binary.LittleEndian.Uint32(pageData[headPos+12 : headPos+16])
					foundOpusHead = true
					fmt.Printf("Found OpusHead: sampleRate=%d, preSkip=%d\n", sampleRate, preSkip)
				}
			}
		}

		// Keep track of last valid granule position
		if granulePos != 0 {
			lastGranule = granulePos
		}

		// Move to next page
		i += pageSize
	}

	if !foundOpusHead {
		fmt.Println("Warning: OpusHead not found, using default values")
	}

	// Calculate duration based on granule position
	if lastGranule > 0 {
		// Formula for duration: (lastGranule - preSkip) / sampleRate
		durationSeconds := float64(lastGranule-uint64(preSkip)) / float64(sampleRate)
		duration = uint32(math.Ceil(durationSeconds))
		fmt.Printf("Calculated Opus duration from granule: %f seconds (lastGranule=%d)\n",
			durationSeconds, lastGranule)
	} else {
		// Fallback to rough estimation if granule position not found
		fmt.Println("Warning: No valid granule position found, using estimation")
		durationEstimate := float64(len(data)) / 2000.0 // Very rough approximation
		duration = uint32(durationEstimate)
	}

	// Make sure we have a reasonable duration (at least 1 second, at most 300 seconds)
	if duration < 1 {
		duration = 1
	} else if duration > 300 {
		duration = 300
	}

	// Generate waveform
	waveform = placeholderWaveform(duration)

	fmt.Printf("Ogg Opus analysis: size=%d bytes, calculated duration=%d sec, waveform=%d bytes\n",
		len(data), duration, len(waveform))

	return duration, waveform, nil
}

// min returns the smaller of x or y
func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}

// placeholderWaveform generates a synthetic waveform for WhatsApp voice messages
// that appears natural with some variability based on the duration
func placeholderWaveform(duration uint32) []byte {
	// WhatsApp expects a 64-byte waveform for voice messages
	const waveformLength = 64
	waveform := make([]byte, waveformLength)

	// Seed the random number generator for consistent results with the same duration
	rand.Seed(int64(duration))

	// Create a more natural looking waveform with some patterns and variability
	// rather than completely random values

	// Base amplitude and frequency - longer messages get faster frequency
	baseAmplitude := 35.0
	frequencyFactor := float64(min(int(duration), 120)) / 30.0

	for i := range waveform {
		// Position in the waveform (normalized 0-1)
		pos := float64(i) / float64(waveformLength)

		// Create a wave pattern with some randomness
		// Use multiple sine waves of different frequencies for more natural look
		val := baseAmplitude * math.Sin(pos*math.Pi*frequencyFactor*8)
		val += (baseAmplitude / 2) * math.Sin(pos*math.Pi*frequencyFactor*16)

		// Add some randomness to make it look more natural
		val += (rand.Float64() - 0.5) * 15

		// Add some fade-in and fade-out effects
		fadeInOut := math.Sin(pos * math.Pi)
		val = val * (0.7 + 0.3*fadeInOut)

		// Center around 50 (typical voice baseline)
		val = val + 50

		// Ensure values stay within WhatsApp's expected range (0-100)
		if val < 0 {
			val = 0
		} else if val > 100 {
			val = 100
		}

		waveform[i] = byte(val)
	}

	return waveform
}
