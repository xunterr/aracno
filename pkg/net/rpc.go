package net

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
)

type RpcHandleFunc func(Context, Request) Response

type Request = Message

type Response struct {
	status byte
	body   io.Reader
}

func (res Response) Body() io.Reader {
	return res.body
}

func (res Response) Status() byte {
	return res.status
}

func Status(status byte, body io.Reader) Response {
	return Response{
		status: status,
		body:   body,
	}
}

func RpcError(err error) Response {
	return Status(1, strings.NewReader(err.Error()))
}

func RpcOK(b []byte) Response {
	return Status(0, bytes.NewReader(b))
}

func (res Response) ToMsg() Message {
	return Message{
		body: io.MultiReader(bytes.NewReader([]byte{res.status}), res.body),
	}
}

func ResFromMsg(msg Message) (Response, error) {
	body := msg.Body()
	buf := make([]byte, 1)
	if _, err := io.ReadFull(body, buf); err != nil {
		return Response{}, err
	}

	return Response{
		status: buf[0],
		body:   body,
	}, nil
}

type Rpc struct {
	mu sync.Mutex
	s  *Stream
}

func NewRpc(s *Stream) *Rpc {
	return &Rpc{
		s: s,
	}
}

func (r *Rpc) Request(req Request) (Response, error) {
	//defer r.s.Close()
	r.mu.Lock()
	defer r.mu.Unlock()

	err := r.s.Send(req)
	if err != nil {
		return Response{}, err
	}

	resMsg, err := r.s.Recv()
	if err != nil {
		return Response{}, err
	}
	return ResFromMsg(resMsg)
}

func (r *Rpc) RequestProto(req proto.Message, res proto.Message) error {
	reqBytes, err := proto.Marshal(req)
	if err != nil {
		return err
	}

	request := Message{body: bytes.NewReader(reqBytes)}
	response, err := r.Request(request)
	if err != nil {
		return err
	}

	p, err := io.ReadAll(response.Body())
	if err != nil {
		return err
	}

	if response.Status() != 0 {
		return errors.New(string(p))
	}

	return proto.Unmarshal(p, res)
}

func RpcHandle(h RpcHandleFunc) HandleFunc {
	return func(ctx Context, s *Stream) {
		defer s.Close()
		req, err := s.Recv()
		if err != nil {
			return
		}

		res := h(ctx, req)
		resMsg := res.ToMsg()
		_ = s.Send(resMsg)
	}
}
