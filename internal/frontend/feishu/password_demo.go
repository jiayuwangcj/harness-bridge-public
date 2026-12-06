package feishu

import (
	"context"
	"os"
	"path/filepath"
	"syscall"

	"github.com/jiayuwangcj/harness-bridge-public/internal/conversation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const passwordDemoValue = "HB-TEST"

func renderPasswordDemo(c p.CardContent) (string, error) {
	if c.Text != passwordDemoValue || c.Title != "" || len(c.Buttons) != 0 {
		return "", p.ErrInvalid
	}
	return `{
		"schema":"2.0",
		"config":{"enable_forward":false},
		"header":{"template":"blue","title":{"tag":"plain_text","content":"密码框显示测试"}},
		"body":{"elements":[
			{"tag":"markdown","content":"请只输入 **HB-TEST**，观察字符是否显示成圆点。请勿填写真实密码。"},
			{"tag":"input","element_id":"demo_password","input_type":"password","width":"fill",
			 "show_icon":true,"max_length":7,"label":{"tag":"plain_text","content":"测试值"},
			 "placeholder":{"tag":"plain_text","content":"输入 HB-TEST"}}
		]}
	}`, nil
}

func PasswordDemo(ctx context.Context, raw []byte, task, attempt string, statusOnly bool) (p.CardStatus, error) {
	frontend, err := New(raw)
	if err != nil {
		return p.CardStatus{}, err
	}
	r := frontend.(*runner)
	if len(r.config.Routes) != 1 || task == "" || attempt == "" {
		return p.CardStatus{}, p.ErrInvalid
	}
	path := filepath.Join(r.config.StateDir, "password-demo.sqlite")
	db, err := drivers.SQLite(ctx, path)
	if err != nil {
		return p.CardStatus{}, p.ErrUnavailable
	}
	defer db.Close()
	lock, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return p.CardStatus{}, p.ErrUnavailable
	}
	defer lock.Close()
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return p.CardStatus{}, p.ErrConflict
	}
	origin := r.config.Routes[0].Origin
	sender := r.cardSender.(cardSender)
	sender.render = renderPasswordDemo
	service, err := conversation.Open(ctx, db, []p.Origin{origin}, r.client, sender)
	if err != nil {
		return p.CardStatus{}, err
	}
	id := p.Key("feishu-password-demo", task, attempt)
	op := p.CardOperation{Version: p.CardVersion, ID: id, Parent: task, Attempt: attempt, Origin: origin, Action: "send", Card: &p.CardContent{Text: passwordDemoValue}}
	if statusOnly {
		op.Action, op.Handle, op.Card = "status", id, nil
	}
	return service.Operation(ctx, op)
}
