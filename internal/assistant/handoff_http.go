package assistant

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/open-personal-ai/framework/pkg/contracts"
)

func legacyUserRole(w http.ResponseWriter,r *http.Request) bool {
	id,bound:=r.Context().Value(authIdentityKey{}).(DeviceIdentity)
	if bound && id.Role!="" && id.Role!="user" { writeAPIError(w,403,"forbidden","device role is not authorized"); return false }
	return true
}

func (s *Server) handoffStore(w http.ResponseWriter) (HandoffRoutineStore,bool) {
	store,ok:=s.ledger.(HandoffRoutineStore)
	if !ok { writeAPIError(w,503,"store_unavailable",ErrStoreUnavailable.Error()) }
	return store,ok
}

func (s *Server) registerHandoffRoutes() {
	s.mux.HandleFunc("POST /v1/handoffs",s.requireAuth(s.handleSubmitHandoff))
	s.mux.HandleFunc("GET /v1/handoffs",s.requireAuth(s.handleListHandoffs))
	s.mux.HandleFunc("GET /v1/handoffs/{id}",s.requireAuth(s.handleGetHandoff))
	s.mux.HandleFunc("POST /v1/handoffs/{id}/dispatch",s.requireAuth(s.handleDispatchHandoff))
	s.mux.HandleFunc("POST /v1/handoffs/{id}/reconcile",s.requireAuth(s.handleReconcileHandoff))
	s.mux.HandleFunc("POST /v1/handoffs/{id}/worker-claim",s.requireAuth(s.handleWorkerClaim))
	s.mux.HandleFunc("POST /v1/handoffs/{id}/verification",s.requireAuth(s.handleVerification))
	s.mux.HandleFunc("POST /v1/handoffs/{id}/cancel",s.requireAuth(s.handleCancelHandoff))
	s.mux.HandleFunc("POST /v1/routines",s.requireAuth(s.handleCreateRoutine))
	s.mux.HandleFunc("PUT /v1/routines/{id}",s.requireAuth(s.handleUpdateRoutine))
	s.mux.HandleFunc("GET /v1/routines",s.requireAuth(s.handleListRoutines))
	s.mux.HandleFunc("GET /v1/routines/{id}",s.requireAuth(s.handleGetRoutine))
	s.mux.HandleFunc("POST /v1/routines/{id}/tick",s.requireAuth(s.handleTickRoutine))
}

func writeAPIError(w http.ResponseWriter,status int,code,message string) { writeJSON(w,status,map[string]string{"code":code,"error":message}) }

func decodeHandoffBody(w http.ResponseWriter,r *http.Request,out any) bool {
	raw,err:=io.ReadAll(io.LimitReader(r.Body,262145))
	if err!=nil { writeAPIError(w,400,"invalid_request","invalid JSON body"); return false }
	if len(raw)>262144 { writeAPIError(w,413,"body_too_large","request body exceeds 256 KiB"); return false }
	dec:=json.NewDecoder(bytes.NewReader(raw)); dec.UseNumber()
	if err=checkJSONValue(dec); err!=nil { writeAPIError(w,400,"invalid_request","invalid JSON body"); return false }
	if _,err=dec.Token(); err!=io.EOF { writeAPIError(w,400,"invalid_request","trailing JSON value"); return false }
	dec=json.NewDecoder(bytes.NewReader(raw)); dec.DisallowUnknownFields()
	if err=dec.Decode(out); err!=nil || hasNullValueField(raw,reflect.TypeOf(out)) {
		writeAPIError(w,400,"invalid_request","invalid JSON body"); return false
	}
	return true
}

func checkJSONValue(d *json.Decoder) error {
	t,err:=d.Token(); if err!=nil{return err}
	delim,ok:=t.(json.Delim); if !ok{return nil}
	switch delim {
	case '{':
		seen:=map[string]bool{}
		for d.More() { key,err:=d.Token(); if err!=nil{return err}; k:=key.(string); if seen[k]{return errors.New("duplicate key")}; seen[k]=true; if err=checkJSONValue(d);err!=nil{return err} }
		_,err=d.Token(); return err
	case '[':
		for d.More(){if err:=checkJSONValue(d);err!=nil{return err}}; _,err=d.Token(); return err
	default:return errors.New("invalid delimiter")
	}
}

func hasNullValueField(raw []byte, target reflect.Type) bool {
	var value any
	if json.Unmarshal(raw,&value)!=nil{return true}
	if target.Kind()==reflect.Pointer { target=target.Elem() }
	return nullForType(value,target)
}

func nullForType(value any,target reflect.Type) bool {
	if value==nil { return target.Kind()!=reflect.Pointer && target.Kind()!=reflect.Interface && target.Kind()!=reflect.Map && target.Kind()!=reflect.Slice }
	switch target.Kind() {
	case reflect.Pointer,reflect.Interface: return false
	case reflect.Struct:
		object,ok:=value.(map[string]any);if !ok{return false}
		for i:=0;i<target.NumField();i++ { field:=target.Field(i); if field.PkgPath!=""{continue}; name:=strings.Split(field.Tag.Get("json"),",")[0];if name==""{name=field.Name};child,exists:=object[name];if exists&&nullForType(child,field.Type){return true} }
	case reflect.Slice,reflect.Array:
		array,ok:=value.([]any);if !ok{return false};for _,item:=range array{if nullForType(item,target.Elem()){return true}}
	case reflect.Map:
		object,ok:=value.(map[string]any);if !ok{return false};for _,item:=range object{if nullForType(item,target.Elem()){return true}}
	}
	return false
}

func requestIdentity(r *http.Request) DeviceIdentity {
	id,_:=r.Context().Value(authIdentityKey{}).(DeviceIdentity)
	return id
}

func (s *Server) handleSubmitHandoff(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return}; st,ok:=s.handoffStore(w);if !ok{return}
	var req contracts.HandoffOffer;if !decodeHandoffBody(w,r,&req){return}
	out,fresh,err:=st.Submit(r.Context(),requestIdentity(r),req,s.clock());if err!=nil{s.handoffError(w,err);return}
	status:=200;if fresh{status=201};writeJSON(w,status,out)
}
func (s *Server) handleListHandoffs(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return};st,ok:=s.handoffStore(w);if !ok{return}
	items,err:=st.ListHandoffs(r.Context(),requestIdentity(r));if err!=nil{s.handoffError(w,err);return}
	sort.Slice(items,func(i,j int)bool{return items[i].HandoffID<items[j].HandoffID});writeJSON(w,200,map[string]any{"handoffs":items})
}
func (s *Server) handleGetHandoff(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return};st,ok:=s.handoffStore(w);if !ok{return}
	out,err:=st.GetHandoff(r.Context(),requestIdentity(r),r.PathValue("id"));if err!=nil{s.handoffError(w,err);return};writeJSON(w,200,out)
}
func (s *Server) handleDispatchHandoff(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"dispatcher","worker"){return};st,ok:=s.handoffStore(w);if !ok{return}
	if s.reconciler==nil{writeAPIError(w,503,"dagu_unavailable",ErrDaguUnavailable.Error());return}
	out,pending,err:=NewRoutineScheduler(st,s.reconciler,s.clock).DispatchHandoff(r.Context(),requestIdentity(r),r.PathValue("id"),s.clock())
	if err!=nil{s.handoffError(w,err);return};status:=200;if pending{status=202};writeJSON(w,status,out)
}
func (s *Server) handleReconcileHandoff(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"dispatcher","worker","scheduler"){return};st,ok:=s.handoffStore(w);if !ok{return}
	if s.reconciler==nil{writeAPIError(w,503,"dagu_unavailable",ErrDaguUnavailable.Error());return}
	out,pending,err:=NewRoutineScheduler(st,s.reconciler,s.clock).ReconcileHandoff(r.Context(),requestIdentity(r),r.PathValue("id"),s.clock())
	if err!=nil{s.handoffError(w,err);return};status:=200;if pending{status=202};writeJSON(w,status,out)
}
func (s *Server) handleWorkerClaim(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"dispatcher","worker"){return};st,ok:=s.handoffStore(w);if !ok{return};if s.reconciler==nil{writeAPIError(w,503,"dagu_unavailable",ErrDaguUnavailable.Error());return}
	var req contracts.WorkerClaim;if !decodeHandoffBody(w,r,&req){return};id:=requestIdentity(r)
	h,err:=st.GetHandoff(r.Context(),id,r.PathValue("id"));if err!=nil{s.handoffError(w,err);return}
	obs,err:=s.reconciler.Lookup(r.Context(),RunKey{DAG:h.DaguDAG,RunID:h.DaguRunID});if err!=nil{s.handoffError(w,err);return}
	out,err:=st.Claim(r.Context(),id,r.PathValue("id"),req,obs,s.clock());if err!=nil{s.handoffError(w,err);return};writeJSON(w,200,out)
}
func (s *Server) handleVerification(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"verifier"){return};st,ok:=s.handoffStore(w);if !ok{return};var req contracts.Verification;if !decodeHandoffBody(w,r,&req){return}
	out,err:=st.Verify(r.Context(),requestIdentity(r),r.PathValue("id"),req,s.clock());if err!=nil{s.handoffError(w,err);return};writeJSON(w,200,out)
}
func (s *Server) handleCancelHandoff(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return};st,ok:=s.handoffStore(w);if !ok{return}
	out,err:=st.Cancel(r.Context(),requestIdentity(r),r.PathValue("id"),s.clock());if err!=nil{s.handoffError(w,err);return};writeJSON(w,200,out)
}
func (s *Server) handleCreateRoutine(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return};st,ok:=s.handoffStore(w);if !ok{return};var req contracts.RoutineDefinition;if !decodeHandoffBody(w,r,&req){return}
	out,err:=st.CreateRoutine(r.Context(),requestIdentity(r),req,s.clock());if err!=nil{s.handoffError(w,err);return};writeJSON(w,201,out)
}
func (s *Server) handleUpdateRoutine(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return};st,ok:=s.handoffStore(w);if !ok{return}
	header:=strings.TrimSpace(r.Header.Get("If-Match"));if header==""{writeAPIError(w,428,"precondition_required","If-Match is required");return}
	if len(header)<3||header[0]!='"'||header[len(header)-1]!='"'{writeAPIError(w,400,"invalid_request","If-Match must contain a quoted routine version");return}
	version,err:=strconv.ParseInt(header[1:len(header)-1],10,64);if err!=nil||version<=0{writeAPIError(w,400,"invalid_request","If-Match must contain a routine version");return}
	var req contracts.RoutineDefinition;if !decodeHandoffBody(w,r,&req){return}
	out,err:=st.UpdateRoutine(r.Context(),requestIdentity(r),r.PathValue("id"),version,req,s.clock());if err!=nil{s.handoffError(w,err);return};writeJSON(w,200,out)
}
func (s *Server) handleListRoutines(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return};st,ok:=s.handoffStore(w);if !ok{return};items,err:=st.ListRoutines(r.Context(),requestIdentity(r));if err!=nil{s.handoffError(w,err);return}
	sort.Slice(items,func(i,j int)bool{return items[i].RoutineID<items[j].RoutineID});writeJSON(w,200,map[string]any{"routines":items})
}
func (s *Server) handleGetRoutine(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"user"){return};st,ok:=s.handoffStore(w);if !ok{return};out,err:=st.GetRoutine(r.Context(),requestIdentity(r),r.PathValue("id"));if err!=nil{s.handoffError(w,err);return};writeJSON(w,200,out)
}
func (s *Server) handleTickRoutine(w http.ResponseWriter,r *http.Request) {
	if !requireRole(w,r,"scheduler","dispatcher"){return};st,ok:=s.handoffStore(w);if !ok{return}
	if s.reconciler==nil{writeAPIError(w,503,"dagu_unavailable",ErrDaguUnavailable.Error());return}
	out,err:=NewRoutineScheduler(st,s.reconciler,s.clock).TickRoutine(r.Context(),requestIdentity(r),r.PathValue("id"),s.clock())
	if err!=nil{s.handoffError(w,err);return};writeJSON(w,200,map[string]any{"occurrences":out})
}

func (s *Server) handoffError(w http.ResponseWriter,err error) {
	switch {
	case errors.Is(err,ErrNotFound):writeAPIError(w,404,"not_found","resource not found")
	case errors.Is(err,ErrVersionConflict):writeAPIError(w,409,"version_conflict",err.Error())
	case errors.Is(err,ErrMemoryRevisionStale):writeAPIError(w,409,"memory_revision_stale",err.Error())
	case errors.Is(err,ErrMemoryNotPermitted):writeAPIError(w,403,"memory_not_permitted",err.Error())
	case errors.Is(err,ErrRunMismatch):writeAPIError(w,409,"run_mismatch",err.Error())
	case errors.Is(err,ErrInvalidContract):writeAPIError(w,422,"invalid_contract",err.Error())
	case errors.Is(err,ErrDeadlineExpired):writeAPIError(w,410,"expired",err.Error())
	case errors.Is(err,ErrForbidden):writeAPIError(w,403,"forbidden",err.Error())
	case errors.Is(err,ErrIdempotencyMismatch):writeAPIError(w,409,"idempotency_mismatch",err.Error())
	case errors.Is(err,ErrInvalidTransition):writeAPIError(w,409,"invalid_transition",err.Error())
	case errors.Is(err,ErrStoreUnavailable):writeAPIError(w,503,"store_unavailable",err.Error())
	case errors.Is(err,ErrWorkerUnavailable):writeAPIError(w,503,"worker_unavailable",err.Error())
	case errors.Is(err,ErrDaguUnavailable):writeAPIError(w,503,"dagu_unavailable",err.Error())
	default:s.logger.Error("handoff request failed","error",err.Error());writeAPIError(w,500,"internal_error","internal error")
	}
}

