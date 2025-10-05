package bmatrix

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime"
	"regexp"
	"strings"
	"sync"
	"time"

	"image"
	_ "image/jpeg"
	_ "image/png"
	_ "image/gif"

	"github.com/42wim/matterbridge/bridge"
	"github.com/42wim/matterbridge/bridge/config"
	"github.com/42wim/matterbridge/bridge/helper"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var (
	htmlTag            = regexp.MustCompile("</.*?>")
	htmlReplacementTag = regexp.MustCompile("<[^>]*>")
)

type NicknameCacheEntry struct {
	displayName string
	lastUpdated time.Time
}

type Bmatrix struct {
	mc          *mautrix.Client
	UserID      string
	NicknameMap map[string]NicknameCacheEntry
	RoomMap     map[string]string
	rateMutex   sync.RWMutex
	sync.RWMutex
	*bridge.Config
}

type httpError struct {
	Errcode      string `json:"errcode"`
	Err          string `json:"error"`
	RetryAfterMs int    `json:"retry_after_ms"`
}

type matrixUsername struct {
	plain     string
	formatted string
}

// SubTextMessage represents the new content of the message in edit messages.
type SubTextMessage struct {
	MsgType       string `json:"msgtype"`
	Body          string `json:"body"`
	FormattedBody string `json:"formatted_body,omitempty"`
	Format        string `json:"format,omitempty"`
}

// MessageRelation explains how the current message relates to a previous message.
// Notably used for message edits.


func New(cfg *bridge.Config) bridge.Bridger {
	b := &Bmatrix{Config: cfg}
	b.RoomMap = make(map[string]string)
	b.NicknameMap = make(map[string]NicknameCacheEntry)
	return b
}

func (b *Bmatrix) Connect() error {
	var err error
	b.Log.Infof("Connecting %s", b.GetString("Server"))
	if b.GetString("MxID") != "" && b.GetString("Token") != "" {
		b.mc, err = mautrix.NewClient(
			b.GetString("Server"), id.UserID(b.GetString("MxID")), b.GetString("Token"),
		)
		if err != nil {
			return err
		}
		b.UserID = b.GetString("MxID")
		b.Log.Info("Using existing Matrix credentials")
	} else {
		b.mc, err = mautrix.NewClient(b.GetString("Server"), "", "")
		if err != nil {
			return err
		}
		resp, err := b.mc.Login(context.Background(), &mautrix.ReqLogin{
			Type:       "m.login.password",
			// User:       b.GetString("Login"),
			Password:   b.GetString("Password"),
			// Identifier: mautrix.NewUserIdentifier(b.GetString("Login")),
			Identifier: mautrix.UserIdentifier{
			    Type: mautrix.IdentifierTypeUser,
			    User: b.GetString("Login"),
			},
			StoreCredentials: true,
		})
		if err != nil {
			return err
		}
		// b.mc.SetCredentials(resp.UserID, resp.AccessToken)
		b.UserID = string(resp.UserID)
		b.Log.Info("Connection succeeded")
	}
	go b.handlematrix()
	return nil
}

func (b *Bmatrix) Disconnect() error {
	return nil
}

func (b *Bmatrix) JoinChannel(channel config.ChannelInfo) error {
	return b.retry(func() error {
		b.Log.Infof("Channel Name: %s", channel.Name)
		resp, err := b.mc.JoinRoom(context.Background(), channel.Name,
			&mautrix.ReqJoinRoom{
		        Via: nil,        // opt
		        Reason: "",      // opt
		    })
		if err != nil {
			return err
		}

		b.Lock()
		b.RoomMap[string(resp.RoomID)] = channel.Name
		b.Unlock()

		return nil
	})
}

func (b *Bmatrix) Send(msg config.Message) (string, error) {
	b.Log.Debugf("=> Receiving %#v", msg)

	channel := b.getRoomID(msg.Channel)
	b.Log.Debugf("Channel %s maps to channel id %s", msg.Channel, channel)

	username := newMatrixUsername(msg.Username)

	body := username.plain + msg.Text
	formattedBody := username.formatted + helper.ParseMarkdown(msg.Text)

	if b.GetBool("SpoofUsername") {
		// https://spec.matrix.org/v1.3/client-server-api/#mroommember
		type stateMember struct {
			AvatarURL   string `json:"avatar_url,omitempty"`
			DisplayName string `json:"displayname"`
			Membership  string `json:"membership"`
		}

		// TODO: reset username afterwards with DisplayName: null ?
		m := stateMember{
			AvatarURL:   "",
			DisplayName: username.plain,
			Membership:  "join",
		}

		_, err := b.mc.SendStateEvent(context.Background(), id.RoomID(channel), event.StateMember, string(b.UserID), m)
		if err == nil {
			body = msg.Text
			formattedBody = helper.ParseMarkdown(msg.Text)
		}
	}

	// Make a action /me of the message
	if msg.Event == config.EventUserAction {
		m := event.MessageEventContent{
			MsgType:       event.MsgEmote,
			Body:          body,
			FormattedBody: formattedBody,
			Format:        event.FormatHTML,
		}

		if b.GetBool("HTMLDisable") {
			m.Format = ""
			m.FormattedBody = ""
		}

		msgID := ""

		err := b.retry(func() error {
			resp, err := b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)
			if err != nil {
				return err
			}

			msgID = string(resp.EventID)

			return err
		})

		return msgID, err
	}

	// Delete message
	if msg.Event == config.EventMsgDelete {
		if msg.ID == "" {
			return "", nil
		}

		msgID := ""

		err := b.retry(func() error {
			resp, err := b.mc.RedactEvent(context.Background(), id.RoomID(channel), id.EventID(msg.ID), mautrix.ReqRedact{})
			if err != nil {
				return err
			}

			msgID = string(resp.EventID)

			return err
		})

		return msgID, err
	}

	// Upload a file if it exists
	if msg.Extra != nil {
		for _, rmsg := range helper.HandleExtra(&msg, b.General) {
			rmsg := rmsg

			err := b.retry(func() error {
				_, err := b.mc.SendText(context.Background(), id.RoomID(channel), rmsg.Username+rmsg.Text)

				return err
			})
			if err != nil {
				b.Log.Errorf("sendText failed: %s", err)
			}
		}
		// check if we have files to upload (from slack, telegram or mattermost)
		if len(msg.Extra["file"]) > 0 {
			return b.handleUploadFiles(&msg, string(channel))
		}
	}

	// Edit message if we have an ID
	if msg.ID != "" {
		rmsg := event.MessageEventContent{
			Body:          body,
			MsgType:       event.MsgText,
			Format:        event.FormatHTML,
			FormattedBody: formattedBody,
		}

		newContent := &event.MessageEventContent{
			Body:          rmsg.Body,
			FormattedBody: rmsg.FormattedBody,
			Format:        rmsg.Format,
			MsgType:       event.MsgText,
		}
		rmsg.NewContent = newContent

		if b.GetBool("HTMLDisable") {
			rmsg.Format = ""
			rmsg.FormattedBody = ""
			rmsg.NewContent.Format = ""
			rmsg.NewContent.FormattedBody = ""
		}

		rmsg.RelatesTo = &event.RelatesTo{
			EventID: id.EventID(msg.ID),
			Type:    event.RelReplace,
		}

		var msgID string
		err := b.retry(func() error {
			resp, err := b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, rmsg)
			if err != nil {
				return err
			}
			msgID = string(resp.EventID)
			return nil
		})
		if err != nil {
			return "", err
		}

		return msgID, nil
	}

	// Use notices to send join/leave events
	if msg.Event == config.EventJoinLeave {
		m := event.MessageEventContent{
			MsgType:       event.MsgNotice,
			Body:          body,
			FormattedBody: formattedBody,
			Format:        event.FormatHTML,
		}

		if b.GetBool("HTMLDisable") {
			m.Format = ""
			m.FormattedBody = ""
		}



		var msgID string
		err := b.retry(func() error {
			resp, err := b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)
			if err != nil {
				return err
			}
			msgID = string(resp.EventID)
			return nil
		})
		if err != nil {
			return "", err
		}

		return msgID, nil
	}

	if msg.ParentValid() {
		m := event.MessageEventContent{
			MsgType:       event.MsgText,
			Body:          body,
			FormattedBody: formattedBody,
			Format:        event.FormatHTML,
		}

		if b.GetBool("HTMLDisable") {
			m.Format = ""
			m.FormattedBody = ""
		}

		m.RelatesTo = &event.RelatesTo{
			InReplyTo: &event.InReplyTo{
				EventID: id.EventID(msg.ParentID),
			},
		}

		var (
			resp *mautrix.RespSendEvent
			err  error
		)

		err = b.retry(func() error {
			resp, err = b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)

			return err
		})
		if err != nil {
			return "", err
		}

		return string(resp.EventID), err
	}

	if b.GetBool("HTMLDisable") {
		var (
			resp *mautrix.RespSendEvent
			err  error
		)

		err = b.retry(func() error {
			resp, err = b.mc.SendText(context.Background(), id.RoomID(channel), body)

			return err
		})
		if err != nil {
			return "", err
		}

		return string(resp.EventID), err
	}

	// Post normal message with HTML support (eg riot.im)
	var (
		resp *mautrix.RespSendEvent
		err  error
	)

	err = b.retry(func() error {
		m := event.MessageEventContent{
			MsgType:       event.MsgText,
			Body:          body,
			FormattedBody: formattedBody,
			Format:        event.FormatHTML,
		}
		resp, err = b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)

		return err
	})
	if err != nil {
		return "", err
	}

	return string(resp.EventID), err
}

func (b *Bmatrix) handlematrix() {
	syncer := b.mc.Syncer.(*mautrix.DefaultSyncer)
	// syncer.OnEventType(event.EventRedaction, b.handleEvent)
	// syncer.OnEventType(event.EventMessage, b.handleEvent)
	// syncer.OnEventType(event.StateMember, b.handleMemberChange)
	syncer.OnEventType(event.EventRedaction, func(ctx context.Context, ev *event.Event) {
		b.handleEvent(ev)
	})
	syncer.OnEventType(event.EventMessage, func(ctx context.Context, ev *event.Event) {
		b.handleEvent(ev)
	})
	syncer.OnEventType(event.StateMember, func(ctx context.Context, ev *event.Event) {
		b.handleMemberChange(ev)
	})
	go func() {
		for {
			if b == nil {
				return
			}
			if err := b.mc.Sync(); err != nil {
				b.Log.Println("Sync() returned ", err)
			}
		}
	}()
}

func (b *Bmatrix) handleEdit(ev *event.Event, rmsg config.Message) bool {
	var msg event.MessageEventContent
	if err := json.Unmarshal(ev.Content.VeryRaw, &msg); err != nil {
		return false
	}

	if msg.RelatesTo == nil || msg.RelatesTo.Type != event.RelReplace {
		return false
	}

	if msg.NewContent == nil {
		return false
	}

	if b.GetBool("EditDisable") {
		return true
	}

	rmsg.ID = string(msg.RelatesTo.EventID)
	rmsg.Text = msg.NewContent.Body
	rmsg.Text += b.GetString("EditSuffix")
	b.Remote <- rmsg

	return true
}

func (b *Bmatrix) handleReply(ev *event.Event, rmsg config.Message) bool {
	var msg event.MessageEventContent
	if err := json.Unmarshal(ev.Content.VeryRaw, &msg); err != nil {
		return false
	}

	if msg.RelatesTo == nil || msg.RelatesTo.InReplyTo == nil {
		return false
	}

	body := rmsg.Text

	if !b.GetBool("keepquotedreply") {
		for strings.HasPrefix(body, "> ") {
			lineIdx := strings.IndexRune(body, '\n')
			if lineIdx == -1 {
				body = ""
			} else {
				body = body[(lineIdx + 1):]
			}
		}
	}

	rmsg.Text = body
	rmsg.ParentID = string(msg.RelatesTo.InReplyTo.EventID)
	b.Remote <- rmsg

	return true
}

func (b *Bmatrix) handleMemberChange(ev *event.Event) {
	if ev.Type != event.StateMember {
		return
	}
	var content event.MemberEventContent
	if err := json.Unmarshal(ev.Content.VeryRaw, &content); err != nil {
		return
	}

	// Update the displayname on join messages, according to https://matrix.org/docs/spec/client_server/r0.6.1#events-on-change-of-profile-information
	if content.Membership == event.MembershipJoin {
		if content.Displayname != "" {
			b.cacheDisplayName(string(ev.Sender), content.Displayname)
		}
	}
}

func (b *Bmatrix) handleEvent(ev *event.Event) {
	b.Log.Debugf("== Receiving event: %#v", ev)

	if string(ev.Sender) == string(b.UserID) {
		return
	}

	b.RLock()
	channel, ok := b.RoomMap[string(ev.RoomID)]
	b.RUnlock()
	if !ok {
		b.Log.Debugf("Unknown room %s", ev.RoomID)
		return
	}

	// Build base message
	rmsg := config.Message{
		Username: b.getDisplayName(string(ev.Sender)),
		Channel:  channel,
		Account:  b.Account,
		UserID:   string(ev.Sender),
		ID:       string(ev.ID),
		Avatar:   b.getAvatarURL(string(ev.Sender)),
	}

	if b.GetBool("NoHomeServerSuffix") {
		re := regexp.MustCompile("(.*?):.*")
		rmsg.Username = re.ReplaceAllString(rmsg.Username, `$1`)
	}

	// === Handle redactions ===
	if ev.Type == event.EventRedaction {
		rmsg.Event = config.EventMsgDelete
		rmsg.ID = string(ev.Redacts)
		rmsg.Text = config.EventMsgDelete
		b.Remote <- rmsg
		return
	}

	// === Handle message events ===
	if ev.Type == event.EventMessage {
		var msg event.MessageEventContent
		if err := json.Unmarshal(ev.Content.VeryRaw, &msg); err != nil {
			b.Log.Errorf("invalid message content: %v", err)
			return
		}

		rmsg.Text = msg.Body

		switch msg.MsgType {
		case event.MsgEmote:
			rmsg.Event = config.EventUserAction
		case event.MsgText, event.MsgNotice:
			// Normal messages don't need Event set (defaults to empty string)
		}

		// Check for edits (m.replace)
		if b.handleEdit(ev, rmsg) {
			return
		}

		// Check for replies
		if b.handleReply(ev, rmsg) {
			return
		}

		// Handle attachments (image, file, etc.)
		if b.containsAttachmentStruct(msg) {
			if err := b.handleDownloadFileStruct(&rmsg, msg); err != nil {
				b.Log.Errorf("download failed: %#v", err)
			}
		}

		b.Log.Debugf("<= Sending message from %s on %s to gateway", ev.Sender, b.Account)
		b.Remote <- rmsg

		// Mark as read
		if err := b.mc.MarkRead(context.Background(), ev.RoomID, ev.ID); err != nil {
			b.Log.Errorf("couldn't mark message as read %s", err.Error())
		}
	}
}

// containsAttachmentStruct checks if a message event contains attachment
func (b *Bmatrix) containsAttachmentStruct(msg event.MessageEventContent) bool {
	// Check if this is an image, video, audio, or file message type
	switch msg.MsgType {
	case event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile:
		return true
	default:
		return false
	}
}

// handleDownloadFileStruct handles file download from event content
func (b *Bmatrix) handleDownloadFileStruct(rmsg *config.Message, msg event.MessageEventContent) error {
	if msg.URL == "" {
		return fmt.Errorf("no URL in message content")
	}

	rmsg.Extra = make(map[string][]interface{})

	// Convert mxc:// URL to download URL
	url := string(msg.URL)
	url = strings.Replace(url, "mxc://", b.GetString("Server")+"/_matrix/client/v1/media/download/", -1)

	name := msg.Body
	if name == "" {
		name = "file"
	}

	// Get file info
	var size uint64
	var mtype string
	if msg.Info != nil {
		if msg.Info.Size > 0 {
			size = uint64(msg.Info.Size)
		}
		if msg.Info.MimeType != "" {
			mtype = msg.Info.MimeType
		}
	}

	// Check if we have an image uploaded without extension
	if !strings.Contains(name, ".") {
		if msg.MsgType == event.MsgImage {
			if mtype != "" {
				mext, _ := mime.ExtensionsByType(mtype)
				if len(mext) > 0 {
					name += mext[0]
				}
			} else {
				name += ".png"
			}
		}
	}

	// Download the file
	data, err := helper.DownloadFileAuth(url, "Bearer "+b.mc.AccessToken)
	if err != nil {
		return fmt.Errorf("download %s failed %#v", url, err)
	}

	// Add file to message
	helper.HandleDownloadSize(b.Log, rmsg, name, int64(size), b.General)
	helper.HandleDownloadData(b.Log, rmsg, name, rmsg.Text, url, data, b.General)

	return nil
}

// handleDownloadFile handles file download
func (b *Bmatrix) handleDownloadFile(rmsg *config.Message, content map[string]interface{}) error {
	var (
		ok                        bool
		url, name, msgtype, mtype string
		info                      map[string]interface{}
		size                      float64
	)

	rmsg.Extra = make(map[string][]interface{})
	if url, ok = content["url"].(string); !ok {
		return fmt.Errorf("url isn't a %T", url)
	}
	// https://github.com/matrix-org/matrix-spec-proposals/blob/main/proposals/3916-authentication-for-media.md
	url = strings.Replace(url, "mxc://", b.GetString("Server")+"/_matrix/client/v1/media/download/", -1)

	if info, ok = content["info"].(map[string]interface{}); !ok {
		return fmt.Errorf("info isn't a %T", info)
	}
	if size, ok = info["size"].(float64); !ok {
		return fmt.Errorf("size isn't a %T", size)
	}
	if name, ok = content["body"].(string); !ok {
		return fmt.Errorf("name isn't a %T", name)
	}
	if msgtype, ok = content["msgtype"].(string); !ok {
		return fmt.Errorf("msgtype isn't a %T", msgtype)
	}
	if mtype, ok = info["mimetype"].(string); !ok {
		return fmt.Errorf("mtype isn't a %T", mtype)
	}

	// check if we have an image uploaded without extension
	if !strings.Contains(name, ".") {
		if msgtype == "m.image" {
			mext, _ := mime.ExtensionsByType(mtype)
			if len(mext) > 0 {
				name += mext[0]
			}
		} else {
			// just a default .png extension if we don't have mime info
			name += ".png"
		}
	}

	// check if the size is ok
	err := helper.HandleDownloadSize(b.Log, rmsg, name, int64(size), b.General)
	if err != nil {
		return err
	}
	// actually download the file
	data, err := helper.DownloadFileAuth(url, "Bearer "+b.mc.AccessToken)
	if err != nil {
		return fmt.Errorf("download %s failed %#v", url, err)
	}
	// add the downloaded data to the message
	helper.HandleDownloadData(b.Log, rmsg, name, "", url, data, b.General)
	return nil
}

// handleUploadFiles handles native upload of files.
func (b *Bmatrix) handleUploadFiles(msg *config.Message, channel string) (string, error) {
	for _, f := range msg.Extra["file"] {
		if fi, ok := f.(config.FileInfo); ok {
			b.handleUploadFile(msg, channel, &fi)
		}
	}
	return "", nil
}

// handleUploadFile handles native upload of a file.
func (b *Bmatrix) handleUploadFile(msg *config.Message, channel string, fi *config.FileInfo) {
	username := newMatrixUsername(msg.Username)
	sp := strings.Split(fi.Name, ".")
	mtype := mime.TypeByExtension("." + sp[len(sp)-1])
	// image and video uploads send no username, we have to do this ourself here #715
	err := b.retry(func() error {
		m := event.MessageEventContent{
			MsgType:       event.MsgText,
			Body:          username.plain + fi.Comment,
			FormattedBody: username.formatted + fi.Comment,
			Format:        event.FormatHTML,
		}
		_, err := b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)
		return err
	})
	if err != nil {
		b.Log.Errorf("file comment failed: %#v", err)
	}

	b.Log.Debugf("uploading file: %s %s", fi.Name, mtype)

	var res *mautrix.RespMediaUpload

	err = b.retry(func() error {
		res, err = b.mc.UploadMedia(context.Background(), mautrix.ReqUploadMedia{
			Content:       bytes.NewReader(*fi.Data),
			ContentLength: int64(len(*fi.Data)),
			ContentType:   mtype,
			FileName:      fi.Name,
		})
		return err
	})

	if err != nil {
		b.Log.Errorf("file upload failed: %#v", err)
		return
	}

	switch {
	case strings.Contains(mtype, "video"):
		b.Log.Debugf("sendVideo %s", res.ContentURI)
		err = b.retry(func() error {
			m := event.MessageEventContent{
				MsgType: event.MsgVideo,
				Body:    fi.Name,
				URL:     id.ContentURIString(res.ContentURI.String()),
			}
			_, err = b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)
			return err
		})
		if err != nil {
			b.Log.Errorf("sendVideo failed: %#v", err)
		}
	case strings.Contains(mtype, "image"):
		b.Log.Debugf("sendImage %s", res.ContentURI)
		cfg, format, _ := image.DecodeConfig(bytes.NewReader(*fi.Data)) // optional prüfen

		b.Log.Debugf("Image format detected: %s (%dx%d)", format, cfg.Width, cfg.Height)

		img := event.MessageEventContent{
			MsgType: event.MsgImage,
			Body:    fi.Name,
			URL:     id.ContentURIString(res.ContentURI.String()),
			Info: &event.FileInfo{
				Height:   cfg.Height,
				Width:    cfg.Width,
				MimeType: mtype,
				Size:     len(*fi.Data),
			},
		}
		err = b.retry(func() error {
			_, err = b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, img)
			return err
		})
		if err != nil {
			b.Log.Errorf("sendImage failed: %#v", err)
		}
	case strings.Contains(mtype, "audio"):
		b.Log.Debugf("sendAudio %s", res.ContentURI)
		err = b.retry(func() error {
			m := event.MessageEventContent{
				MsgType: event.MsgAudio,
				Body:    fi.Name,
				URL:     id.ContentURIString(res.ContentURI.String()),
				Info: &event.FileInfo{
					MimeType: mtype,
					Size:     len(*fi.Data),
				},
			}
			_, err = b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)
			return err
		})
		if err != nil {
			b.Log.Errorf("sendAudio failed: %#v", err)
		}
	default:
		b.Log.Debugf("sendFile %s", res.ContentURI)
		err = b.retry(func() error {
			m := event.MessageEventContent{
				MsgType: event.MsgFile,
				Body:    fi.Name,
				URL:     id.ContentURIString(res.ContentURI.String()),
				Info: &event.FileInfo{
					MimeType: mtype,
					Size:     len(*fi.Data),
				},
			}
			_, err = b.mc.SendMessageEvent(context.Background(), id.RoomID(channel), event.EventMessage, m)
			return err
		})
		if err != nil {
			b.Log.Errorf("sendFile failed: %#v", err)
		}
	}
	b.Log.Debugf("result: %#v", res)
}
