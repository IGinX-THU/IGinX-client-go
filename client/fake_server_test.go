package client

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/THUIGinX/IGinX-client-go/rpc"
	"github.com/apache/thrift/lib/go/thrift"
)

// fakeServer is an IGinX that answers the requests a test needs, and panics on others. Requests go
// through a real connection, so the tests cover the encoding of the requests as well.
type fakeServer struct {
	rpc.IService
	listener net.Listener

	mu         sync.Mutex
	conns      []net.Conn
	lastId     int64
	opened     []int64
	closed     []int64
	openStatus *rpc.Status // the answer to openSession, if not a success

	handle func(req interface{}) (interface{}, error) // answers all requests but the ones on sessions
}

func ok() *rpc.Status {
	return &rpc.Status{Code: SuccessCode}
}

func failure(code int32, message string) *rpc.Status {
	return &rpc.Status{Code: code, Message: &message}
}

func startFakeServer(t *testing.T, firstId int64) *fakeServer {
	t.Helper()
	server := &fakeServer{lastId: firstId - 1}
	server.listen(t, "127.0.0.1:0")
	t.Cleanup(server.stop)
	return server
}

func (f *fakeServer) listen(t *testing.T, address string) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	f.listener = listener
	processor := rpc.NewIServiceProcessor(f)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns = append(f.conns, conn)
			f.mu.Unlock()
			go func() {
				protocol := thrift.NewTBinaryProtocolConf(thrift.NewTSocketFromConnConf(conn, nil), nil)
				for {
					if more, _ := processor.Process(context.Background(), protocol, protocol); !more {
						_ = conn.Close()
						return
					}
				}
			}()
		}
	}()
}

// dropConnections makes the open connections fail, while new ones are still accepted.
func (f *fakeServer) dropConnections() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, conn := range f.conns {
		_ = conn.Close()
	}
	f.conns = nil
}

func (f *fakeServer) stop() {
	_ = f.listener.Close()
	f.dropConnections()
}

func (f *fakeServer) address() (host, port string) {
	host, port, _ = net.SplitHostPort(f.listener.Addr().String())
	return host, port
}

func (f *fakeServer) sessions() (opened, closed []int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.opened...), append([]int64(nil), f.closed...)
}

func (f *fakeServer) setOpenStatus(status *rpc.Status) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.openStatus = status
}

func (f *fakeServer) OpenSession(_ context.Context, _ *rpc.OpenSessionReq) (*rpc.OpenSessionResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.openStatus != nil {
		return &rpc.OpenSessionResp{Status: f.openStatus}, nil
	}
	f.lastId++
	id := f.lastId
	f.opened = append(f.opened, id)
	return &rpc.OpenSessionResp{Status: ok(), SessionId: &id}, nil
}

func (f *fakeServer) CloseSession(_ context.Context, req *rpc.CloseSessionReq) (*rpc.Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = append(f.closed, req.SessionId)
	return ok(), nil
}

func (f *fakeServer) status(req interface{}) (*rpc.Status, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.Status), nil
}

func (f *fakeServer) GetReplicaNum(_ context.Context, req *rpc.GetReplicaNumReq) (*rpc.GetReplicaNumResp, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.GetReplicaNumResp), nil
}

func (f *fakeServer) ExecuteSql(_ context.Context, req *rpc.ExecuteSqlReq) (*rpc.ExecuteSqlResp, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.ExecuteSqlResp), nil
}

func (f *fakeServer) ExecuteStatement(_ context.Context, req *rpc.ExecuteStatementReq) (*rpc.ExecuteStatementResp, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.ExecuteStatementResp), nil
}

func (f *fakeServer) FetchResults(_ context.Context, req *rpc.FetchResultsReq) (*rpc.FetchResultsResp, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.FetchResultsResp), nil
}

func (f *fakeServer) QueryData(_ context.Context, req *rpc.QueryDataReq) (*rpc.QueryDataResp, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.QueryDataResp), nil
}

func (f *fakeServer) LoadUDF(_ context.Context, req *rpc.LoadUDFReq) (*rpc.LoadUDFResp, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.LoadUDFResp), nil
}

func (f *fakeServer) CommitTransformJob(_ context.Context, req *rpc.CommitTransformJobReq) (*rpc.CommitTransformJobResp, error) {
	resp, err := f.handle(req)
	if err != nil {
		return nil, err
	}
	return resp.(*rpc.CommitTransformJobResp), nil
}

func (f *fakeServer) InsertRowRecords(_ context.Context, req *rpc.InsertRowRecordsReq) (*rpc.Status, error) {
	return f.status(req)
}

func (f *fakeServer) InsertColumnRecords(_ context.Context, req *rpc.InsertColumnRecordsReq) (*rpc.Status, error) {
	return f.status(req)
}

func (f *fakeServer) DeleteColumns(_ context.Context, req *rpc.DeleteColumnsReq) (*rpc.Status, error) {
	return f.status(req)
}

func (f *fakeServer) UpdateUser(_ context.Context, req *rpc.UpdateUserReq) (*rpc.Status, error) {
	return f.status(req)
}

func openSession(t *testing.T, server *fakeServer) *Session {
	t.Helper()
	host, port := server.address()
	session := NewSessionWithDefaultUser(host, port)
	if err := session.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}
