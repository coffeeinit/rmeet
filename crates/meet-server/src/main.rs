//! Meet-like Rust SFU v1 (combined, no phases).
//! Separate audio/video/screen channels; audio protected; simulcast
//! low->high; last-N=9; top-3 audio; dynacast; pacing+priority queues;
//! dedup; PLI coalescing; keyframe-gated layer switch; buffer pools;
//! batch UDP I/O; DSCP; edge-ready allocator/cascade hooks; metrics;
//! room codes + lobby knock/accept; SFU sharded by room across
//! MEET_SFU_SHARDS threads/UDP ports. str0m frame API terminates
//! SRTP/RTCP: 1 decrypt, shared Arc frame, 1 encrypt per viewer,
//! seq/ts rewrite + RTX/NACK inside str0m (see README honesty notes).
mod batch_io;
mod security;
use axum::{body::Bytes,extract::{DefaultBodyLimit,Path,State,ws::{Message,Utf8Bytes,WebSocket,WebSocketUpgrade}},
    http::{header,HeaderMap,StatusCode}, middleware,
    response::{Html,IntoResponse,Json}, routing::{get,post}, serve::ListenerExt, Router};
use security::{clean_text,token,token_eq,Guard,Limits,MsgBudget,RateLimiter};
use serde::{Deserialize,Serialize};
use sfu_core::*;
use std::collections::{HashMap,HashSet,VecDeque};
use std::net::{SocketAddr,UdpSocket};
use std::sync::atomic::{AtomicU64,Ordering};
use std::sync::{mpsc,Arc,Mutex,Weak};
use std::time::{Duration,Instant,SystemTime,UNIX_EPOCH};
use str0m::change::{SdpAnswer,SdpOffer,SdpPendingOffer};
use str0m::channel::ChannelId;
use str0m::media::{Direction,KeyframeRequest,KeyframeRequestKind,MediaData,MediaKind,Mid,Rid};
use str0m::net::{Protocol,Receive};
use str0m::{Candidate,Event,IceConnectionState,Input,Output,Rtc};

static METRICS:Metrics=Metrics::new();
struct Metrics{joins:AtomicU64,frames_in:AtomicU64,frames_fwd:AtomicU64,audio_fwd:AtomicU64,
    video_fwd:AtomicU64,screen_fwd:AtomicU64,dropped_dup:AtomicU64,dropped_stale:AtomicU64,
    dropped_policy:AtomicU64,pli_sent:AtomicU64,pli_suppressed:AtomicU64,knocks:AtomicU64,
    accepted:AtomicU64,rejected:AtomicU64,udp_tx:AtomicU64,udp_rx:AtomicU64}
impl Metrics{const fn new()->Self{Self{joins:AtomicU64::new(0),frames_in:AtomicU64::new(0),
    frames_fwd:AtomicU64::new(0),audio_fwd:AtomicU64::new(0),video_fwd:AtomicU64::new(0),
    screen_fwd:AtomicU64::new(0),dropped_dup:AtomicU64::new(0),dropped_stale:AtomicU64::new(0),
    dropped_policy:AtomicU64::new(0),pli_sent:AtomicU64::new(0),pli_suppressed:AtomicU64::new(0),
    knocks:AtomicU64::new(0),accepted:AtomicU64::new(0),rejected:AtomicU64::new(0),
    udp_tx:AtomicU64::new(0),udp_rx:AtomicU64::new(0)}}
    fn render(&self,participants:u64)->String{
        let g=|a:&AtomicU64|a.load(Ordering::Relaxed);
        format!("# meet sfu v1\nmeet_sfu_shards {}\nmeet_participants {}\nmeet_joins_total {}\nmeet_frames_in_total {}\nmeet_frames_forwarded_total {}\nmeet_audio_forwarded_total {}\nmeet_video_forwarded_total {}\nmeet_screen_forwarded_total {}\nmeet_dropped_duplicate_total {}\nmeet_dropped_stale_video_total {}\nmeet_dropped_policy_total {}\nmeet_pli_sent_total {}\nmeet_pli_suppressed_total {}\nmeet_knocks_total {}\nmeet_accepted_total {}\nmeet_rejected_total {}\nmeet_udp_tx_total {}\nmeet_udp_rx_total {}\n",
        SFU_SHARDS.load(Ordering::Relaxed),participants,g(&self.joins),g(&self.frames_in),g(&self.frames_fwd),g(&self.audio_fwd),
        g(&self.video_fwd),g(&self.screen_fwd),g(&self.dropped_dup),g(&self.dropped_stale),
        g(&self.dropped_policy),g(&self.pli_sent),g(&self.pli_suppressed),g(&self.knocks),
        g(&self.accepted),g(&self.rejected),g(&self.udp_tx),g(&self.udp_rx))}}
// Media participants per SFU shard (max 8 shards); /metrics sums
// them. A single global overwritten by each shard thread would race.
const MAX_SFU_SHARDS:usize=8;
static PARTICIPANTS:[AtomicU64;MAX_SFU_SHARDS]=
    [const{AtomicU64::new(0)};MAX_SFU_SHARDS];
static SFU_SHARDS:AtomicU64=AtomicU64::new(1);
static NEXT_ID:AtomicU64=AtomicU64::new(1);


// ---------- signaling / lobby state ----------
// Lock sharding: the outer lobby lock guards only the room map
// (<=10 entries, held for a hash lookup + Arc clone). Each room has
// its own lock, so a 1024-person presence flush / decide_all in one
// meeting no longer stalls signaling in the other nine, and the
// flusher builds payloads outside any lock (snapshot, then build).
#[derive(Default)]
struct Lobby{
    rooms:HashMap<String,RoomRef>,
}
type RoomRef=Arc<Mutex<RoomState>>;
fn lock_room(r:&RoomRef)->std::sync::MutexGuard<'_,RoomState>{
    r.lock().unwrap_or_else(|e|e.into_inner())
}
#[derive(Default)]
struct RoomState{
    created_at:u64, // epoch secs
    host_name:String,
    host_token:String,
    host_tx:Option<SigTx>,
    host_conn_id:Option<String>, // current host connection (reconnect race guard)
    guests:HashMap<String,Guest>,
    join_tokens:HashSet<String>,
    // Resume tokens for admitted guests whose internet cut: token ->
    // name. Rotated on each resume, revoked when host removes the
    // participant, dies with the room. Lets a dropped guest rejoin
    // without knocking again (host already admitted them once).
    resume_tokens:HashMap<String,String>,
    members:HashMap<String,Member>, // conn_id -> member state
    locked:bool, // host locked the room: new guests cannot knock
    recording:bool, // host is recording (client-side); indicator for all
    // Fan-out coalescing (1024-member rooms): presence is state, so
    // only the latest list is ever sent, at an adaptive interval;
    // knocks and chat are batched by the flusher task (100ms).
    presence_dirty:bool,
    last_presence:Option<Instant>,
    pending_knocks:Vec<(String,String)>, // (guest_id, name) not yet sent to host
    // Chat is a simple share channel (Jana): best-effort, bounded,
    // drop-oldest, no history/reliability machinery. (name, text)
    chat_queue:VecDeque<(String,String)>,
    // Set when the room is deleted: connections cache their RoomRef,
    // so this is how they learn the room is gone (their cached Arc
    // outlives the map entry). All handlers no-op on a closed room.
    closed:bool,
    shard:usize, // SFU shard this room is pinned to (media thread+UDP port)
}
/// Signaling sender: payload is `Utf8Bytes` (a refcounted Bytes), so
/// broadcasting one presence frame to 1024 members clones a pointer
/// per recipient AND hands it to the socket with no copy at all.
/// (Arc<str> still forced an 80KB to_string() copy per recipient at
/// the socket boundary: ~80MB of churn per presence flush at 1024.)
#[derive(Clone)]
struct SigTx(tokio::sync::mpsc::Sender<Utf8Bytes>);
impl SigTx{
    fn try_send(&self,msg:String){ let _=self.0.try_send(Utf8Bytes::from(msg)); }
    fn send_arc(&self,msg:Utf8Bytes){ let _=self.0.try_send(msg); }
}
struct Guest{name:String,tx:SigTx}
// Server-side member state, mirrored to clients via presence broadcasts.
struct Member{name:String,tx:SigTx,
    muted:bool,camera_off:bool,hand:bool,host:bool,
    resume:Option<String>} // guest resume token, revoked on remove
impl Member{fn new(name:String,tx:SigTx,host:bool)->Self{
    Self{name,tx,muted:false,camera_off:false,hand:false,host,resume:None}}}
type Shared=Arc<Mutex<Lobby>>;
/// Lock the lobby, recovering from poisoning instead of panicking the
/// whole signaling plane if some other handler panicked while holding it.
fn lock_lobby(l:&Shared)->std::sync::MutexGuard<'_,Lobby>{
    l.lock().unwrap_or_else(|e|e.into_inner())
}
/// One SFU shard: its own media thread (sfu_loop) and UDP port.
/// A room is pinned to exactly one shard at creation, so track
/// propagation/forwarding stay shard-local with no shared mutable
/// state and no cross-shard packet hop; 10 rooms spread over up to
/// 4 shards use 4 cores of media CPU instead of saturating one.
/// A single room (even 1024 webinar) stays on one shard by design.
#[derive(Clone)]
struct SfuShard{tx:mpsc::Sender<SfuMsg>,udp_addr:SocketAddr,
    rooms:Arc<AtomicU64>} // live rooms pinned here (least-loaded pick)
#[derive(Clone)]
struct App{ lobby:Shared, shards:Arc<Vec<SfuShard>>,
    // /config payload pre-serialized once at startup; cloning Bytes
    // is a refcount bump (was: deep-clone a serde Value per request).
    ice:Bytes, limits:Limits }
fn room_ref(app:&App,code:&str)->Option<RoomRef>{
    lock_lobby(&app.lobby).rooms.get(code).cloned()
}
enum SfuMsg{ New(Box<NewClient>), CloseRoom(String), Kick{room:String,name:String} }
impl App{
    fn shard(&self,idx:usize)->&SfuShard{
        // idx is assigned from this vec at room creation; clamp is
        // belt-and-braces so a bad index can never panic signaling
        &self.shards[idx.min(self.shards.len()-1)]
    }
    /// Least-loaded shard by pinned-room count (ties: lowest index).
    fn pick_shard(&self)->usize{
        least_loaded(&self.shards.iter()
            .map(|s|s.rooms.load(Ordering::Relaxed)).collect::<Vec<_>>())
    }
}
fn least_loaded(loads:&[u64])->usize{
    loads.iter().enumerate().min_by_key(|(_,l)|*l).map(|(i,_)|i).unwrap_or(0)
}
/// MEET_SFU_SHARDS parse: default min(cores,4), clamp 1..=8.
/// Garbage/zero fall back to the default / single shard safely.
fn sfu_shard_count(env:Option<&str>,cores:usize)->usize{
    let default=cores.clamp(1,4);
    env.and_then(|v|v.trim().parse::<usize>().ok())
        .map(|n|n.clamp(1,MAX_SFU_SHARDS)).unwrap_or(default)
}
struct NewClient{rtc:Rtc,room:String,name:String,id:u64}

#[derive(Serialize)] struct RoomResp{code:String,host_token:String,link:String}
async fn create_room(State(app):State<App>)
    ->Result<Json<RoomResp>,(StatusCode,Json<ErrResp>)>{
    let host_token=token();
    let created_at=SystemTime::now().duration_since(UNIX_EPOCH)
        .unwrap_or_default().as_secs();
    let mut l=lock_lobby(&app.lobby);
    if l.rooms.len()>=app.limits.max_rooms{
        return Err(err(StatusCode::SERVICE_UNAVAILABLE,"too_many_rooms",
            "This server already has the maximum number of meetings.              Delete a finished meeting and try again."));
    }
    // room codes are short by design; retry on the rare collision
    let mut code=room_code(&security::rand_bytes(16));
    while l.rooms.contains_key(&code){ code=room_code(&security::rand_bytes(16)); }
    let shard=app.pick_shard();
    app.shards[shard].rooms.fetch_add(1,Ordering::Relaxed);
    l.rooms.insert(code.clone(),Arc::new(Mutex::new(
        RoomState{created_at,host_token:host_token.clone(),shard,..Default::default()})));
    Ok(Json(RoomResp{link:format!("/room/{code}"),code,host_token}))
}
#[derive(Serialize)] struct RoomInfo{code:String,link:String,created_at:u64,participants:usize,
    capacity:usize,guests:usize,host:String,locked:bool,shard:usize}
fn room_info(app:&App,code:&str,r:&RoomState)->RoomInfo{RoomInfo{code:code.to_string(),
    link:format!("/room/{code}"),created_at:r.created_at,participants:r.members.len(),
    capacity:app.limits.max_participants,guests:r.guests.len(),
    host:if r.host_name.is_empty(){"(not joined yet)".into()}else{r.host_name.clone()},locked:r.locked,shard:r.shard}}
async fn list_rooms(State(app):State<App>)->Json<Vec<RoomInfo>>{
    // snapshot refs under the map lock, read each room under its own
    let refs:Vec<(String,RoomRef)>={let l=lock_lobby(&app.lobby);
        l.rooms.iter().map(|(c,r)|(c.clone(),r.clone())).collect()};
    let mut v:Vec<RoomInfo>=refs.iter()
        .map(|(c,r)|room_info(&app,c,&lock_room(r))).collect();
    v.sort_by_key(|a|std::cmp::Reverse(a.created_at));
    Json(v)
}
#[derive(Serialize)] struct ErrResp{error:String,message:String}
fn err(status:StatusCode,error:&str,message:&str)->(StatusCode,Json<ErrResp>){
    (status,Json(ErrResp{error:error.into(),message:message.into()}))}
async fn get_room(State(app):State<App>,Path(code):Path<String>)
    ->Result<Json<RoomInfo>,(StatusCode,Json<ErrResp>)>{
    if !valid_room_code(&code){
        return Err(err(StatusCode::BAD_REQUEST,"invalid_room_code",
            "That is not a valid room code (expected like abc-defg-hij)."));}
    match room_ref(&app,&code){
        Some(r)=>Ok(Json(room_info(&app,&code,&lock_room(&r)))),
        None=>Err(err(StatusCode::NOT_FOUND,"room_not_found",
            "This room does not exist. Check the link, or create a new meeting.")),
    }
}
// Deleting a room requires the host token issued at creation
// (`x-host-token` header, stored by the creator's browser) or the
// optional MEET_ADMIN_TOKEN (`x-admin-token`). No accounts needed,
// but strangers who only know the room code cannot delete it.
async fn delete_room(State(app):State<App>,Path(code):Path<String>,headers:HeaderMap)
    ->Result<StatusCode,(StatusCode,Json<ErrResp>)>{
    let given=|name:&str|headers.get(name).and_then(|v|v.to_str().ok()).unwrap_or("");
    let Some(rref)=room_ref(&app,&code) else{
        return Err(err(StatusCode::NOT_FOUND,"room_not_found","This room does not exist."));};
    let (targets,shard):(Vec<SigTx>,usize)={
        let mut room=lock_room(&rref);
        let host_ok=token_eq(given("x-host-token"),&room.host_token);
        let admin_ok=app.limits.admin_token.as_deref()
            .map(|t|token_eq(given("x-admin-token"),t)).unwrap_or(false);
        if !host_ok&&!admin_ok{
            return Err(err(StatusCode::FORBIDDEN,"not_host",
                "Only the host who created this room can delete it."));
        }
        // mark closed first: cached RoomRefs in live connections
        // must stop acting on this room immediately
        room.closed=true;
        (room.members.values().map(|m|m.tx.clone())
            .chain(room.guests.values().map(|g|g.tx.clone())).collect(),room.shard)
    };
    // remove from the map; a racing second delete finds it gone
    if lock_lobby(&app.lobby).rooms.remove(&code).is_none(){
        return Err(err(StatusCode::NOT_FOUND,"room_not_found","This room does not exist."));
    }
    let msg=Utf8Bytes::from(serde_json::json!({"type":"room_closed","room":code,
        "message":"This room was deleted."}).to_string());
    for t in targets{ t.send_arc(msg.clone()); }
    app.shard(shard).rooms.fetch_sub(1,Ordering::Relaxed);
    let _=app.shard(shard).tx.send(SfuMsg::CloseRoom(code)); // kick media peers
    Ok(StatusCode::NO_CONTENT)
}
// offer stays unparsed until room/token validation passes, so a random
// room gets room_not_found even if the SDP is malformed
#[derive(Deserialize)] struct JoinReq{room:String,name:String,join_token:String,offer:serde_json::Value}
#[derive(Serialize)] struct JoinResp{answer:SdpAnswer,participant_id:u64}
async fn join(State(app):State<App>,Json(req):Json<JoinReq>)
    ->Result<Json<JoinResp>,(StatusCode,Json<ErrResp>)>{
    if !valid_room_code(&req.room){
        return Err(err(StatusCode::BAD_REQUEST,"invalid_room_code",
            "That is not a valid room code (expected like abc-defg-hij)."));}
    let shard={
        // Only rooms actually created via POST /rooms can be joined.
        // (Previously entry().or_default() silently created a room for any
        // code, and an empty join_token matched the empty host_token.)
        let Some(rref)=room_ref(&app,&req.room) else{
            return Err(err(StatusCode::NOT_FOUND,"room_not_found",
                "This room does not exist. Check the link, or create a new meeting."));};
        let mut room=lock_room(&rref);
        if room.closed{
            return Err(err(StatusCode::NOT_FOUND,"room_not_found",
                "This room does not exist. Check the link, or create a new meeting."));}
        // host token reusable; guest join tokens single-use; empty never valid
        let host_ok=token_eq(&req.join_token,&room.host_token);
        if !host_ok && room.members.len()>=app.limits.max_participants{
            return Err(err(StatusCode::CONFLICT,"room_full",
                "This room is full."));}
        if req.join_token.is_empty() || (!host_ok && !room.join_tokens.remove(&req.join_token)){
            return Err(err(StatusCode::FORBIDDEN,"not_admitted",
                "You have not been admitted to this room. Ask to join from the lobby first."));
        }
        room.shard
    };
    let mut rtc=Rtc::builder().set_stats_interval(Some(Duration::from_secs(5))).build(Instant::now());
    // ICE candidate carries this room's shard UDP port
    let candidate=Candidate::host(app.shard(shard).udp_addr,"udp")
        .map_err(|_|err(StatusCode::INTERNAL_SERVER_ERROR,"server_error","Server error."))?;
    rtc.add_local_candidate(candidate);
    let offer:SdpOffer=serde_json::from_value(req.offer)
        .map_err(|_|err(StatusCode::BAD_REQUEST,"bad_offer","Invalid WebRTC offer."))?;
    let answer=rtc.sdp_api().accept_offer(offer)
        .map_err(|_|err(StatusCode::BAD_REQUEST,"bad_offer","Invalid WebRTC offer."))?;
    let id=NEXT_ID.fetch_add(1,Ordering::Relaxed);
    METRICS.joins.fetch_add(1,Ordering::Relaxed);
    let _=app.shard(shard).tx.send(SfuMsg::New(Box::new(NewClient{rtc,room:req.room,name:clean_text(&req.name,40),id})));
    Ok(Json(JoinResp{answer,participant_id:id}))
}
async fn signal_ws(State(app):State<App>,ws:WebSocketUpgrade)->impl IntoResponse{
    // Buffer caps are THE memory squeeze: tungstenite defaults to
    // 128KB read + 128KB write buffers PER CONNECTION, so 1024
    // signaling sockets could pin ~256MB before any real state.
    // Signaling frames are small (presence at 1024 members is the
    // largest, ~90KB, and it is one shared payload); 4KB initial
    // buffers grow only as a frame actually needs, and a consumer
    // that lets >512KB pile up unread is disconnected (backpressure
    // instead of unbounded buffering for a dead/slow client).
    ws.max_message_size(64*1024).max_frame_size(64*1024)
        .read_buffer_size(4096).write_buffer_size(4096)
        .max_write_buffer_size(if app.limits.low_ram{256*1024}else{512*1024})
        .on_upgrade(move |socket| signal_conn(socket,app))
}
async fn signal_conn(mut socket:WebSocket,app:App){
    // Bounded channel: backpressure. Presence/chat/knock coalescing
    // keeps a 1024-member room from needing deep per-connection
    // queues; a full queue drops (presence supersedes itself on the
    // next flush, chat is best-effort by design).
    let (raw_tx,mut rx)=tokio::sync::mpsc::channel::<Utf8Bytes>(app.limits.sig_queue);
    let tx=SigTx(raw_tx);
    let conn_id=token();
    let mut my_room=String::new(); let mut my_name=String::new(); let mut is_host=false;
    // cached at hello: per-message handlers lock only this room
    let mut my_room_ref:Option<RoomRef>=None;
    let mut hello_done=false; // one successful hello per connection
    // Half-open detection: ping regularly, drop connections that
    // send nothing (not even a pong) within the timeout. Without
    // this, an internet cut with no FIN/RST leaves a ghost member
    // in presence until TCP gives up hours later.
    let mut last_seen=Instant::now();
    let mut ping_tick=tokio::time::interval(
        Duration::from_secs(app.limits.ws_ping_secs as u64));
    ping_tick.tick().await; // consume immediate first tick
    let ws_timeout=Duration::from_secs(app.limits.ws_timeout_secs as u64);
    let mut budget=MsgBudget::new(app.limits.ws_msg_per_sec);
    // Fan-out-expensive message classes get tighter budgets: one chat
    // in a full room is 1024 deliveries, however cheap it was to send.
    let mut chat_budget=MsgBudget::new(5);
    let mut reaction_budget=MsgBudget::new(5);
    let mut caption_budget=MsgBudget::new(10);
    loop{
        tokio::select!{
            _=ping_tick.tick()=>{
                if last_seen.elapsed()>ws_timeout{break;} // ghost: cut
                if socket.send(Message::Ping(Vec::new().into())).await.is_err(){break;}
            }
            msg=socket.recv()=>{
                // Ping/Pong/Binary count as liveness, not disconnects
                // (previously any non-Text frame broke the connection,
                // which would have killed every client on first pong).
                let text=match msg{
                    Some(Ok(Message::Text(t)))=>{last_seen=Instant::now();t}
                    Some(Ok(Message::Ping(p)))=>{
                        last_seen=Instant::now();
                        if socket.send(Message::Pong(p)).await.is_err(){break;}
                        continue;
                    }
                    Some(Ok(Message::Pong(_)))|Some(Ok(Message::Binary(_)))=>{
                        last_seen=Instant::now(); continue;
                    }
                    _=>break,
                };
                if !budget.allow(){continue;} // signaling flood guard
                let v:serde_json::Value=match serde_json::from_str(&text){Ok(v)=>v,Err(_)=>continue};
                match v["type"].as_str().unwrap_or(""){
                    "hello" if !hello_done=>{
                        my_room=v["room"].as_str().unwrap_or("").to_string();
                        my_name=clean_text(v["name"].as_str().unwrap_or("Guest"),40);
                        if my_name.is_empty(){my_name="Guest".into();}
                        let role=v["role"].as_str().unwrap_or("guest");
                        let tok=v["token"].as_str().unwrap_or("").to_string();
                        let rref=if valid_room_code(&my_room){room_ref(&app,&my_room)}else{None};
                        let Some(rref)=rref else{
                            // random link/code/text: reject, never auto-create
                            tx.try_send(serde_json::json!({"type":"error","error":"room_not_found",
                                "message":"This room does not exist. Check the link, or create a new meeting."}).to_string());
                            my_room.clear(); continue;
                        };
                        let mut room=lock_room(&rref);
                        if room.closed{
                            tx.try_send(serde_json::json!({"type":"error","error":"room_not_found",
                                "message":"This room does not exist. Check the link, or create a new meeting."}).to_string());
                            my_room.clear(); continue;
                        }
                        if role=="host" && !token_eq(&tok,&room.host_token){
                            tx.try_send(serde_json::json!({"type":"error","error":"invalid_host_token",
                                "message":"Host token does not match this room. Join as a guest instead."}).to_string());
                            my_room.clear(); continue;
                        }
                        if role=="host"{
                            // host may (re)join even when the room is locked
                            is_host=true; hello_done=true;
                            room.host_tx=Some(tx.clone());
                            room.host_conn_id=Some(conn_id.clone());
                            room.host_name=my_name.clone();
                            room.members.insert(conn_id.clone(),Member::new(my_name.clone(),tx.clone(),true));
                            tx.try_send(serde_json::json!({"type":"accepted","join_token":room.host_token}).to_string());
                        } else if room.resume_tokens.contains_key(&tok){
                            // Admitted guest reconnecting after a cut:
                            // no second knock. Token rotates (old one
                            // dies here), lock does not apply (already
                            // admitted once), cap still does.
                            if room.members.len()>=app.limits.max_participants{
                                tx.try_send(serde_json::json!({"type":"error","error":"room_full",
                                    "message":"This room is full."}).to_string());
                                my_room.clear(); continue;
                            }
                            room.resume_tokens.remove(&tok);
                            hello_done=true;
                            let jt=token(); room.join_tokens.insert(jt.clone());
                            let rt=token();
                            room.resume_tokens.insert(rt.clone(),my_name.clone());
                            let mut m=Member::new(my_name.clone(),tx.clone(),false);
                            m.resume=Some(rt.clone());
                            room.members.insert(conn_id.clone(),m);
                            tx.try_send(serde_json::json!({"type":"accepted",
                                "join_token":jt,"resume_token":rt,"resumed":true}).to_string());
                        } else if room.locked{
                            // locked: not added as guest, no knock reaches the host
                            tx.try_send(serde_json::json!({"type":"locked",
                                "message":"This meeting is locked by the host."}).to_string());
                            my_room.clear(); continue;
                        } else if room.members.len()>=app.limits.max_participants{
                            tx.try_send(serde_json::json!({"type":"error","error":"room_full",
                                "message":"This room is full."}).to_string());
                            my_room.clear(); continue;
                        } else if room.guests.len()>=app.limits.max_guests{
                            tx.try_send(serde_json::json!({"type":"error","error":"lobby_full",
                                "message":"Too many people are waiting to join. Try again shortly."}).to_string());
                            my_room.clear(); continue;
                        } else {
                            hello_done=true;
                            METRICS.knocks.fetch_add(1,Ordering::Relaxed);
                            room.guests.insert(conn_id.clone(),Guest{name:my_name.clone(),tx:tx.clone()});
                            // batched to the host by the flusher (knock_batch):
                            // 1023 individual knocks would overflow any bounded
                            // host channel; one batch per 100ms cannot.
                            room.pending_knocks.push((conn_id.clone(),my_name.clone()));
                            if room.host_tx.is_none(){
                                tx.try_send(serde_json::json!({"type":"waiting_host"}).to_string());
                            }
                        }
                        drop(room); my_room_ref=Some(rref);
                        broadcast_presence(&my_room_ref);
                    }
                    "decide" if is_host=>{
                        let gid=v["guest_id"].as_str().unwrap_or("").to_string();
                        let accept=v["accept"].as_bool().unwrap_or(false);
                        if let Some(rref)=&my_room_ref{
                            let mut room=lock_room(rref);
                            if let Some(g)=if room.closed{None}else{room.guests.remove(&gid)}{
                                if accept && room.members.len()>=app.limits.max_participants{
                                    g.tx.try_send(serde_json::json!({"type":"error","error":"room_full",
                                        "message":"This room is full."}).to_string());
                                } else if accept{
                                    METRICS.accepted.fetch_add(1,Ordering::Relaxed);
                                    let jt=token(); room.join_tokens.insert(jt.clone());
                                    let rt=token();
                                    room.resume_tokens.insert(rt.clone(),g.name.clone());
                                    let mut m=Member::new(g.name.clone(),g.tx.clone(),false);
                                    m.resume=Some(rt.clone());
                                    room.members.insert(gid.clone(),m);
                                    g.tx.try_send(serde_json::json!({"type":"accepted","join_token":jt,"resume_token":rt}).to_string());
                                } else {
                                    METRICS.rejected.fetch_add(1,Ordering::Relaxed);
                                    g.tx.try_send(serde_json::json!({"type":"rejected"}).to_string());
                                }
                            }
                        }
                        broadcast_presence(&my_room_ref);
                    }
                    "decide_all" if is_host=>{
                        // Batch admit/reject the whole waiting queue in one
                        // message (10+ simultaneous knocks must not need
                        // 10 popups or 10 round trips). Cap still enforced
                        // per guest: overflow guests get room_full.
                        let accept=v["accept"].as_bool().unwrap_or(false);
                        // collect notifications, send after dropping the
                        // room lock: 1023 try_sends must not stall the room
                        let mut notes:Vec<(SigTx,String)>=vec![];
                        if let Some(rref)=&my_room_ref{
                            let mut room=lock_room(rref);
                            if !room.closed{
                            let guests:Vec<(String,Guest)>=room.guests.drain().collect();
                            room.pending_knocks.clear();
                            for (gid,g) in guests{
                                if accept && room.members.len()>=app.limits.max_participants{
                                    notes.push((g.tx.clone(),serde_json::json!({"type":"error","error":"room_full",
                                        "message":"This room is full."}).to_string()));
                                } else if accept{
                                    METRICS.accepted.fetch_add(1,Ordering::Relaxed);
                                    let jt=token(); room.join_tokens.insert(jt.clone());
                                    let rt=token();
                                    room.resume_tokens.insert(rt.clone(),g.name.clone());
                                    let mut m=Member::new(g.name.clone(),g.tx.clone(),false);
                                    m.resume=Some(rt.clone());
                                    room.members.insert(gid,m);
                                    notes.push((g.tx.clone(),serde_json::json!({"type":"accepted","join_token":jt,"resume_token":rt}).to_string()));
                                } else {
                                    METRICS.rejected.fetch_add(1,Ordering::Relaxed);
                                    notes.push((g.tx.clone(),serde_json::json!({"type":"rejected"}).to_string()));
                                }
                            }
                            }
                        }
                        for (t,m) in notes{ t.try_send(m); }
                        broadcast_presence(&my_room_ref);
                    }
                    "chat" if is_member(&my_room_ref,&conn_id)=>{
                        // Simple share channel, NOT a reliable messenger:
                        // no persistence, no history, no retry, bounded
                        // drop-oldest queue. Under load chat sheds first;
                        // media/signaling keep the budget.
                        if !chat_budget.allow(){continue;}
                        let text=clean_text(v["text"].as_str().unwrap_or(""),500);
                        if text.is_empty(){continue;}
                        if let Some(rref)=&my_room_ref{
                            let mut r=lock_room(rref);
                            if !r.closed{
                                while r.chat_queue.len()>=app.limits.chat_queue{
                                    r.chat_queue.pop_front();
                                }
                                r.chat_queue.push_back((my_name.clone(),text));
                            }
                        }
                    }
                    "state" if is_member(&my_room_ref,&conn_id)=>{ // mute/camera/screen presence for UI
                        {if let Some(rref)=&my_room_ref{
                         if let Some(m)=lock_room(rref).members.get_mut(&conn_id){
                            if let Some(x)=v["muted"].as_bool(){m.muted=x;}
                            if let Some(x)=v["camera_off"].as_bool(){m.camera_off=x;}
                         }}}
                        broadcast(&my_room_ref,&serde_json::json!({"type":"state","name":my_name,
                            "muted":v["muted"],"camera_off":v["camera_off"],"screen":v["screen"]}).to_string());
                        broadcast_presence(&my_room_ref);
                    }
                    "hand" if is_member(&my_room_ref,&conn_id)=>{
                        let up=v["up"].as_bool().unwrap_or(false);
                        {if let Some(rref)=&my_room_ref{
                         if let Some(m)=lock_room(rref).members.get_mut(&conn_id){
                            m.hand=up;}}}
                        broadcast(&my_room_ref,&serde_json::json!({"type":"hand","name":my_name,"up":up}).to_string());
                        broadcast_presence(&my_room_ref);
                    }
                    "reaction" if is_member(&my_room_ref,&conn_id)=>{
                        if !reaction_budget.allow(){continue;}
                        // allowlist only; anything else is silently ignored
                        const ALLOWED:[&str;9]=["\u{1f44d}","\u{2764}\u{fe0f}","\u{2764}",
                            "\u{1f602}","\u{1f389}","\u{1f44f}","\u{1f62e}","\u{1f64f}","\u{1f525}"];
                        if let Some(e)=v["emoji"].as_str().filter(|e|ALLOWED.contains(e)){
                            broadcast(&my_room_ref,&serde_json::json!({"type":"reaction",
                                "name":my_name,"emoji":e}).to_string());
                        }
                    }
                    "caption" if is_member(&my_room_ref,&conn_id)=>{
                        if !caption_budget.allow(){continue;}
                        let text=clean_text(v["text"].as_str().unwrap_or(""),200);
                        if !text.trim().is_empty(){
                            broadcast(&my_room_ref,&serde_json::json!({"type":"caption","name":my_name,
                                "text":text,"final":v["final"].as_bool().unwrap_or(false)}).to_string());
                        }
                    }
                    "record" if is_host && is_member(&my_room_ref,&conn_id)=>{
                        // Host-only recording state. The recording itself is
                        // client-side (host's browser MediaRecorder -> .webm
                        // download); server only broadcasts the indicator so
                        // every participant knows. No server-side recording.
                        let on=v["on"].as_bool().unwrap_or(false);
                        if let Some(rref)=&my_room_ref{lock_room(rref).recording=on;}
                        broadcast(&my_room_ref,&serde_json::json!({"type":"recording",
                            "on":on,"by":my_name}).to_string());
                        broadcast_presence(&my_room_ref);
                    }
                    "mute_all" if is_host && is_member(&my_room_ref,&conn_id)=>{
                        let targets:Vec<SigTx>=my_room_ref.as_ref()
                            .map(|rref|lock_room(rref).members.values()
                                .filter(|m|!m.host).map(|m|m.tx.clone()).collect())
                            .unwrap_or_default();
                        let msg=Utf8Bytes::from(r#"{"type":"force_mute"}"#);
                        for t in targets{ t.send_arc(msg.clone()); }
                    }
                    "lock" if is_host && is_member(&my_room_ref,&conn_id)=>{
                        let locked=v["locked"].as_bool().unwrap_or(false);
                        if let Some(rref)=&my_room_ref{lock_room(rref).locked=locked;}
                        broadcast_presence(&my_room_ref);
                    }
                    "remove" if is_host && is_member(&my_room_ref,&conn_id)=>{
                        let target=v["id"].as_str().unwrap_or("").to_string();
                        let removed={my_room_ref.as_ref().and_then(|rref|{
                            let mut r=lock_room(rref);
                            if r.closed{None}else{
                                // never remove the host member itself
                                if r.members.get(&target).map(|m|m.host).unwrap_or(true){None}
                                else{
                                    let m=r.members.remove(&target);
                                    // removed = no resume back in
                                    if let Some(rt)=m.as_ref().and_then(|m|m.resume.clone()){
                                        r.resume_tokens.remove(&rt);
                                    }
                                    m
                                }
                            }})};
                        if let Some(m)=removed{
                            m.tx.try_send(serde_json::json!({"type":"removed",
                                "message":"You were removed by the host."}).to_string());
                            // kick their media peer(s) too (matched by room+name)
                            let shard=my_room_ref.as_ref().map(|r|lock_room(r).shard).unwrap_or(0);
                            let _=app.shard(shard).tx.send(SfuMsg::Kick{room:my_room.clone(),name:m.name});
                            broadcast_presence(&my_room_ref);
                        }
                    }
                    _=>{}
                }
            }
            out=rx.recv()=>{
                match out{Some(s)=>{ if socket.send(Message::Text(s)).await.is_err(){break;} }
                          None=>break}
            }
        }
    }
    // cleanup
    let rec_off={
        let mut off=false;
        if let Some(rref)=&my_room_ref{
            let mut room=lock_room(rref);
            room.guests.remove(&conn_id); room.members.remove(&conn_id);
            // Only the CURRENT host connection clears host state: if
            // the host already reconnected on a new socket, this old
            // socket's late cleanup must not kill knock delivery to
            // the new host or stop the recording indicator.
            if is_host && room.host_conn_id.as_deref()==Some(conn_id.as_str()){
                room.host_tx=None; room.host_conn_id=None;
                if room.recording && !room.closed{room.recording=false;off=true;}
            }
        } off};
    if rec_off{
        broadcast(&my_room_ref,&serde_json::json!({"type":"recording",
            "on":false,"by":my_name}).to_string());
    }
    broadcast_presence(&my_room_ref);
}
fn is_member(room:&Option<RoomRef>,conn_id:&str)->bool{
    room.as_ref().map(|rref|{let r=lock_room(rref);
        !r.closed && r.members.contains_key(conn_id)}).unwrap_or(false)
}
fn broadcast(room:&Option<RoomRef>,msg:&str){
    let Some(rref)=room else{return};
    let arc=Utf8Bytes::from(msg);
    let targets:Vec<SigTx>={let r=lock_room(rref);
        if r.closed{vec![]}else{r.members.values().map(|m|m.tx.clone()).collect()}};
    // send outside the room lock: 1024 try_sends must not stall signaling
    for t in targets{ t.send_arc(arc.clone()); }
}
/// Mark presence dirty; the flusher sends only the latest list, at an
/// interval that grows with room size (250ms <=100 members, 1s <=500,
/// 2s above). Without this, 1024 joins = 1024 full-list broadcasts
/// to up to 1024 members (O(N^2) frames of an O(N) payload).
fn broadcast_presence(room:&Option<RoomRef>){
    if let Some(rref)=room{ lock_room(rref).presence_dirty=true; }
}
fn presence_interval(members:usize)->Duration{
    if members>500{Duration::from_secs(2)}
    else if members>100{Duration::from_secs(1)}
    else{Duration::from_millis(250)}
}
/// Minimal JSON string escape for hand-built fan-out payloads.
/// Building presence/chat/knock frames as strings (instead of a
/// serde_json::Value tree of 1024 maps per flush) removes the
/// biggest allocation churn in signaling: one ~90KB string, shared
/// by refcount to every recipient, zero intermediate objects.
fn json_escape_into(out:&mut String,raw:&str){
    for c in raw.chars(){
        match c{
            '"'=>out.push_str("\\\""),
            '\\'=>out.push_str("\\\\"),
            '\n'=>out.push_str("\\n"),
            '\r'=>out.push_str("\\r"),
            '\t'=>out.push_str("\\t"),
            c if (c as u32)<0x20=>{out.push_str(&format!("\\u{:04x}",c as u32));}
            c=>out.push(c),
        }
    }
}

/// 100ms fan-out flusher: knock batches to hosts, chat batches and
/// coalesced presence to members. All payloads refcount-shared.
/// Per room: snapshot under that room's lock only, then build the
/// payload and send with no lock held — a 1024-member presence build
/// (sort + ~18KB string) previously ran under the one global lobby
/// lock and stalled every other room's signaling behind it.
async fn fanout_flusher(app:App){
    let mut ticks:u64=0;
    loop{
        tokio::time::sleep(Duration::from_millis(100)).await;
        ticks+=1;
        // Return freed heap to the OS periodically: glibc otherwise
        // retains peak-RSS arenas indefinitely after a 1024-person
        // room empties (measured: ~54MB retained after one sim).
        if ticks.is_multiple_of(300){ malloc_trim(); }
        let refs:Vec<RoomRef>={let l=lock_lobby(&app.lobby);
            l.rooms.values().cloned().collect()};
        for rref in refs{
            // --- snapshot phase (room lock held, no building) ---
            let (knocks,host_tx,chat,presence,targets)={
                let mut room=lock_room(&rref);
                if room.closed{continue;}
                let knocks=if !room.pending_knocks.is_empty() && room.host_tx.is_some(){
                    std::mem::take(&mut room.pending_knocks).into_iter()
                        .filter(|(id,_)|room.guests.contains_key(id)).collect()
                }else{vec![]};
                // no host yet: knocks stay queued; flushed when host joins
                let host_tx=room.host_tx.clone();
                let chat:Vec<(String,String)>=if !room.chat_queue.is_empty()
                    && !room.members.is_empty(){
                    // best-effort chat: at most 50 per 100ms tick
                    let n=50.min(room.chat_queue.len());
                    room.chat_queue.drain(..n).collect()
                }else{vec![]};
                let presence=if room.presence_dirty{
                    let due=room.last_presence
                        .map(|t|t.elapsed()>=presence_interval(room.members.len()))
                        .unwrap_or(true);
                    if due{
                        room.presence_dirty=false;
                        room.last_presence=Some(Instant::now());
                        // snapshot tuples; sort/build after unlocking
                        let parts:Vec<(String,String,bool,bool,bool,bool)>=
                            room.members.iter().map(|(id,m)|(id.clone(),m.name.clone(),
                                m.muted,m.camera_off,m.hand,m.host)).collect();
                        Some((parts,room.members.len(),room.guests.len(),
                            room.recording,room.locked))
                    }else{None}
                }else{None};
                let targets:Vec<SigTx>=if chat.is_empty()&&presence.is_none(){vec![]}
                    else{room.members.values().map(|m|m.tx.clone()).collect()};
                (knocks,host_tx,chat,presence,targets)
            };
            // --- build + send phase (no lock held) ---
            if !knocks.is_empty(){
                if let Some(host)=host_tx{
                    let mut payload=String::with_capacity(64+knocks.len()*80);
                    payload.push_str("{\"type\":\"knock_batch\",\"guests\":[");
                    for (i,(id,name)) in knocks.iter().enumerate(){
                        if i>0{payload.push(',');}
                        payload.push_str("{\"guest_id\":\"");
                        json_escape_into(&mut payload,id);
                        payload.push_str("\",\"name\":\"");
                        json_escape_into(&mut payload,name);
                        payload.push_str("\"}");
                    }
                    payload.push_str("]}");
                    host.send_arc(Utf8Bytes::from(payload));
                }
            }
            if !chat.is_empty(){
                let mut payload=String::with_capacity(48+chat.len()*64);
                payload.push_str("{\"type\":\"chat_batch\",\"messages\":[");
                for (i,(name,text)) in chat.iter().enumerate(){
                    if i>0{payload.push(',');}
                    payload.push_str("{\"name\":\"");
                    json_escape_into(&mut payload,name);
                    payload.push_str("\",\"text\":\"");
                    json_escape_into(&mut payload,text);
                    payload.push_str("\"}");
                }
                payload.push_str("]}");
                let arc=Utf8Bytes::from(payload);
                for t in &targets{ t.send_arc(arc.clone()); }
            }
            if let Some((mut parts,count,guests,recording,locked))=presence{
                // host first, then hand-raised, then name/id: stable
                // order, and the people panel's first page is useful.
                // Cap listed at 200 (count exact; UI shows "N listed
                // below"): partial-select the top 200 instead of
                // sorting all 1024, then sort only those.
                let cmp=|a:&(String,String,bool,bool,bool,bool),
                         b:&(String,String,bool,bool,bool,bool)|
                    b.5.cmp(&a.5).then_with(||b.4.cmp(&a.4))
                        .then_with(||a.1.cmp(&b.1)).then_with(||a.0.cmp(&b.0));
                if parts.len()>200{
                    parts.select_nth_unstable_by(199,cmp);
                    parts.truncate(200);
                }
                parts.sort_by(cmp);
                let mut payload=String::with_capacity(128+parts.len()*96);
                payload.push_str("{\"type\":\"presence\",\"participants\":[");
                for (i,(id,name,muted,camera_off,hand,host)) in parts.iter().enumerate(){
                    if i>0{payload.push(',');}
                    payload.push_str("{\"id\":\"");
                    json_escape_into(&mut payload,id);
                    payload.push_str("\",\"name\":\"");
                    json_escape_into(&mut payload,name);
                    payload.push_str(&format!(
                        "\",\"muted\":{},\"camera_off\":{},\"hand\":{},\"host\":{}}}",
                        muted,camera_off,hand,host));
                }
                payload.push_str(&format!(
                    "],\"count\":{},\"guests\":{},\"capacity\":{},\"recording\":{},\"locked\":{}}}",
                    count,guests,app.limits.max_participants,recording,locked));
                let arc=Utf8Bytes::from(payload);
                for t in &targets{ t.send_arc(arc.clone()); }
            }
        }
    }
}

/// glibc heap tuning (Linux/gnu only; no-op elsewhere). Evaluated
/// mimalloc/jemalloc: both add a dependency + build complexity for
/// uncertain gain here; the observed problem was arena retention,
/// which mallopt+trim fixes with zero new deps (libc already used).
/// - M_ARENA_MAX=2: tokio workers + SFU thread otherwise each grow
///   their own arena and retain freed presence/chat churn.
/// - M_TRIM_THRESHOLD=64KB: return top-of-heap pages eagerly.
/// - M_MMAP_THRESHOLD=64KB: big transient buffers (presence string)
///   go via mmap and return to the OS on free, never fragment heap.
fn tune_allocator(){
    #[cfg(all(target_os="linux",target_env="gnu"))]
    unsafe{
        libc::mallopt(libc::M_ARENA_MAX,2);
        libc::mallopt(libc::M_TRIM_THRESHOLD,64*1024);
        libc::mallopt(libc::M_MMAP_THRESHOLD,64*1024);
    }
}
fn malloc_trim(){
    #[cfg(all(target_os="linux",target_env="gnu"))]
    unsafe{ libc::malloc_trim(0); }
}

// ---------- SFU ----------
struct TrackIn{origin:u64,mid:Mid,kind:MediaKind,channel:Channel}
struct TrackInEntry{id:Arc<TrackIn>}
#[derive(Clone,Copy,PartialEq,Debug)]
enum OutState{ToOpen,Negotiating(Mid),Open(Mid),ToStop(Mid),NegotiatingStop(Mid)}
struct TrackOut{track_in:Weak<TrackIn>,state:OutState,current_layer:Option<Layer>,pending_layer:Option<Layer>}
impl TrackOut{fn mid(&self)->Option<Mid>{match self.state{OutState::ToOpen=>None,
    OutState::Negotiating(m)|OutState::Open(m)|OutState::ToStop(m)|OutState::NegotiatingStop(m)=>Some(m)}}}

struct Client{
    id:u64,room:String,room_id:u64,name:String,rtc:Rtc,pending:Option<SdpPendingOffer>,cid:Option<ChannelId>,
    tracks_in:Vec<TrackInEntry>,tracks_out:Vec<TrackOut>,
    // (origin,channel) -> tracks_out index. Without this, every
    // forwarded frame linear-scanned tracks_out (up to ~2 entries per
    // publisher in the room: ~2048 at webinar scale) upgrading a Weak
    // at each step. Rebuilt whenever tracks_out shrinks (retain).
    tracks_out_idx:HashMap<(u64,Channel),usize>,
    budget_kbps:u32,audio_level:i32,last_spoke:Instant,muted:bool,camera_off:bool,
    publish_kinds:VecDeque<Channel>,dedup:HashMap<(Mid,Option<Rid>),Dedup>,
    plan:HashMap<(u64,Channel),Option<Layer>>,
    demanded_mask:u8, // dynacast layers last sent (bit per Layer); 0xff = never
    last_speaker:Option<u64>,
    pacer:Pacer<(u64,Channel,Arc<MediaData>)>,seq_rw:SeqRewriter,
    // Poll gating: only poll_output clients that are dirty (input /
    // frame written / control sent / track added), due a str0m
    // timeout, or not polled for 250ms (safety). Idle webinar
    // viewers previously got polled + a Timeout input every loop
    // iteration (~50x/s each).
    dirty:bool,next_timeout:Instant,last_poll:Instant,
}
impl Client{
    fn new(nc:NewClient,room_id:u64,low_ram:bool)->Self{Self{id:nc.id,room:nc.room,room_id,name:nc.name,rtc:nc.rtc,pending:None,cid:None,
        tracks_in:vec![],tracks_out:vec![],tracks_out_idx:HashMap::new(),
        budget_kbps:4000,audio_level:-127,last_spoke:Instant::now(),
        muted:false,camera_off:false,
        publish_kinds:[Channel::Audio,Channel::Video].into_iter().collect(),
        dedup:HashMap::new(),plan:HashMap::new(),demanded_mask:0xff,last_speaker:None,
        // bounded pacing queues; low-RAM halves them
        pacer:if low_ram{Pacer::with_caps(4000,[32,64,128])}else{Pacer::new(4000)},
        seq_rw:SeqRewriter::default(),
        dirty:true,next_timeout:Instant::now(),last_poll:Instant::now()-Duration::from_secs(1)}}
    fn has(&self,ch:Channel)->bool{self.tracks_in.iter().any(|t|t.id.channel==ch)}
    fn send_control(&mut self,json:&str){
        self.dirty=true;
        if let Some(mut ch)=self.cid.and_then(|id|self.rtc.channel(id)){ let _=ch.write(false,json.as_bytes()); }
    }
    fn push_track_out(&mut self,weak:Weak<TrackIn>){
        if let Some(ti)=weak.upgrade(){
            self.tracks_out_idx.insert((ti.origin,ti.channel),self.tracks_out.len());
        }
        self.tracks_out.push(TrackOut{track_in:weak,state:OutState::ToOpen,
            current_layer:None,pending_layer:None});
        self.dirty=true; // negotiate() runs on next poll
    }
    fn rebuild_track_idx(&mut self){
        self.tracks_out_idx.clear();
        for (i,t) in self.tracks_out.iter().enumerate(){
            if let Some(ti)=t.track_in.upgrade(){
                self.tracks_out_idx.insert((ti.origin,ti.channel),i);
            }
        }
    }
    fn track_out(&self,origin:u64,channel:Channel)->Option<&TrackOut>{
        self.tracks_out_idx.get(&(origin,channel))
            .and_then(|&i|self.tracks_out.get(i))
    }
    fn track_out_mut(&mut self,origin:u64,channel:Channel)->Option<&mut TrackOut>{
        let i=*self.tracks_out_idx.get(&(origin,channel))?;
        self.tracks_out.get_mut(i)
    }
}
enum Prop{TrackOpen(u64,u64,Weak<TrackIn>),
    Media(u64,u64,Arc<MediaData>,Channel),Keyframe(u64,KeyframeRequest,u64,Mid)}

fn sfu_loop(shard:usize,socket:UdpSocket,rx:mpsc::Receiver<SfuMsg>,low_ram:bool){
    let local_addr=socket.local_addr()
        .unwrap_or_else(|_|"0.0.0.0:0".parse().expect("static addr"));
    let mut clients:Vec<Client>=vec![];
    let mut queue:VecDeque<Prop>=VecDeque::new();
    let mut pool=BufferPool::new(64);
    let mut bufs:Vec<Vec<u8>>=(0..16).map(|_|pool.get(2048)).collect();
    let mut pli=PliCoalescer::new(Duration::from_millis(500));
    let mut cascade=LoopbackCascade{sent:vec![]};
    let edges=vec![EdgeNode{id:"edge-local".into(),region:std::env::var("MEET_REGION").unwrap_or("local".into()),
        load_pct:10,rtt_ms:5}];
    let _=pick_edge(&edges,"local"); // edge-ready allocator hook
    let mut last_plan=Instant::now()-Duration::from_secs(1);
    let mut tx_batch:Vec<(SocketAddr,Vec<u8>)>=Vec::with_capacity(256);
    let mut scratch=batch_io::BatchScratch::default();
    // room name -> small integer id (Prop/media filtering compares
    // u64, and no String is cloned per media frame)
    let mut room_ids:HashMap<String,u64>=HashMap::new();
    let mut next_room_id:u64=1;
    // source addr -> client id: avoids scanning every client with
    // rtc.accepts() (STUN ufrag parse) per inbound packet. Verified
    // with accepts() on hit; full scan + cache update on miss
    // (new peer, ICE restart, address change).
    let mut addr_cache:HashMap<SocketAddr,u64>=HashMap::new();
    let debug=std::env::var("MEET_DEBUG").is_ok(); // read once, not per iteration
    loop{
        clients.retain(|c|c.rtc.is_alive());
        PARTICIPANTS[shard.min(MAX_SFU_SHARDS-1)]
            .store(clients.len() as u64,Ordering::Relaxed);
        while let Ok(msg)=rx.try_recv(){
            let nc=match msg{
                SfuMsg::CloseRoom(code)=>{
                    for c in clients.iter_mut().filter(|c|c.room==code){ c.rtc.disconnect(); }
                    clients.retain(|c|c.room!=code);
                    continue;
                }
                SfuMsg::Kick{room,name}=>{
                    // host removed this participant: drop their media peer(s)
                    for c in clients.iter_mut().filter(|c|c.room==room&&c.name==name){
                        c.rtc.disconnect(); }
                    clients.retain(|c|!(c.room==room&&c.name==name));
                    continue;
                }
                SfuMsg::New(nc)=>nc,
            };
            let room_id=*room_ids.entry(nc.room.clone()).or_insert_with(||{
                let id=next_room_id; next_room_id+=1; id});
            let mut client=Client::new(*nc,room_id,low_ram);
            // existing tracks in same room -> new client; new client's
            // tracks propagate when MediaAdded fires
            let existing:Vec<Weak<TrackIn>>=clients.iter().filter(|c|c.room_id==room_id)
                .flat_map(|c|c.tracks_in.iter().map(|t|Arc::downgrade(&t.id))).collect();
            for w in existing{ client.push_track_out(w); }
            clients.push(client);
        }
        // policy tick: 250ms small rooms, slower as rooms grow so plan
        // recomputation never starves the media loop at webinar scale
        let tick=if clients.len()>500{Duration::from_secs(1)}
            else if clients.len()>100{Duration::from_millis(500)}
            else{Duration::from_millis(250)};
        if last_plan.elapsed()>=tick{
            last_plan=Instant::now();
            recompute_plans(&mut clients,&mut cascade);
        }
        // drain pacers (audio first inside Pacer)
        for c in clients.iter_mut(){ drain_pacer(c); }
        let mut timeout=Instant::now()+Duration::from_millis(20);
        tx_batch.clear();
        let poll_now=Instant::now();
        for client in clients.iter_mut(){
            if !client.dirty && client.next_timeout>poll_now
                && client.last_poll.elapsed()<Duration::from_millis(250){
                timeout=timeout.min(client.next_timeout);
                continue; // idle viewer: nothing queued, timer not due
            }
            client.dirty=false;
            client.last_poll=poll_now;
            loop{
                if !client.rtc.is_alive(){break;}
                if negotiate(client){break;}
                match client.rtc.poll_output(){
                    // move the datagram out (was: to_vec() copy per packet)
                    Ok(Output::Transmit(t))=>{ tx_batch.push((t.destination,Vec::from(t.contents))); }
                    Ok(Output::Timeout(t))=>{ client.next_timeout=t; timeout=timeout.min(t); break; }
                    Ok(Output::Event(e))=>{ if let Some(p)=handle_event(client,e){
                        // bounded propagation queue: under overload shed
                        // media props (next frame supersedes), never grow
                        // memory; control props (track/keyframe) always pass
                        if queue.len()<8192 || !matches!(p,Prop::Media(..)){
                            queue.push_back(p);
                        } else { METRICS.dropped_policy.fetch_add(1,Ordering::Relaxed); }
                    } }
                    Err(_)=>{ client.rtc.disconnect(); break; }
                }
            }
        }
        if !tx_batch.is_empty(){
            let n=batch_io::send_batch(&socket,&tx_batch,&mut scratch);
            METRICS.udp_tx.fetch_add(n as u64,Ordering::Relaxed);
        }
        if let Some(p)=queue.pop_front(){ propagate(p,&mut clients,&mut pli); continue; }
        let dur=(timeout-Instant::now()).clamp(Duration::from_millis(1),Duration::from_millis(20));
        let _=socket.set_read_timeout(Some(dur));
        for b in bufs.iter_mut(){ if b.len()<2048{b.resize(2048,0);} }
        let received=batch_io::recv_batch(&socket,&mut bufs,16,&mut scratch);
        if debug{eprintln!("loop clients={} recv={}",clients.len(),received.len());}
        for (idx,(source,n)) in received.into_iter().enumerate(){
            METRICS.udp_rx.fetch_add(1,Ordering::Relaxed);
            let contents:Result<str0m::net::DatagramRecv,_>=bufs[idx][..n].try_into();
            if let Ok(contents)=contents{
                let input=Input::Receive(Instant::now(),Receive{proto:Protocol::Udp,source,
                    destination:local_addr,contents});
                // cached route first (verified), full accepts() scan on miss
                let cached=addr_cache.get(&source).copied()
                    .and_then(|id|clients.iter().position(|c|c.id==id))
                    .filter(|&i|clients[i].rtc.accepts(&input));
                let pos=match cached{
                    Some(i)=>Some(i),
                    None=>{
                        let found=clients.iter().position(|c|c.rtc.accepts(&input));
                        if let Some(i)=found{
                            if addr_cache.len()>8192{addr_cache.clear();}
                            addr_cache.insert(source,clients[i].id);
                        }
                        found
                    }
                };
                if let Some(i)=pos{
                    let c=&mut clients[i];
                    c.dirty=true;
                    if c.rtc.handle_input(input).is_err(){ c.rtc.disconnect(); }
                }
            }
        }
        // only fire str0m timeouts that are actually due
        let now=Instant::now();
        for c in clients.iter_mut(){
            if c.next_timeout<=now{
                c.dirty=true;
                let _=c.rtc.handle_input(Input::Timeout(now));
            }
        }
    }
}
fn recompute_plans(clients:&mut [Client],cascade:&mut LoopbackCascade){
    // group by room_id (u64); room name cloned once per room per
    // tick for cascade messages, participant names never cloned
    // (allocator does not read them)
    let room_ids:Vec<u64>=clients.iter().map(|c|c.room_id)
        .collect::<HashSet<u64>>().into_iter().collect();
    for room_id in room_ids{
        let room=clients.iter().find(|c|c.room_id==room_id)
            .map(|c|c.room.clone()).unwrap_or_default();
        // allocator expects larger last_spoke = more recent: invert
        let parts:Vec<Participant>=clients.iter().filter(|c|c.room_id==room_id).map(|c|Participant{
            id:c.id,name:String::new(),audio_level:c.audio_level,
            last_spoke_ms:u64::MAX/2-c.last_spoke.elapsed().as_millis() as u64,
            has_audio:c.has(Channel::Audio),has_video:c.has(Channel::Video),has_screen:c.has(Channel::Screen),
            muted:c.muted,camera_off:c.camera_off}).collect();
        let mut demanded_all:HashMap<u64,HashSet<Layer>>=HashMap::new();
        // Plan cache: at webinar scale almost every subscriber shares
        // the same plan (speaker/screen/top-audio, self not in it).
        // Compute one base plan per budget value with a dummy id and
        // reuse it BY REFERENCE for everyone it does not mention
        // (previously base.clone() deep-cloned its HashMap for each
        // of 1024 subscribers per tick); only mentioned participants
        // (<=13) get an individual allocate().
        let mut base_plans:HashMap<u32,Plan>=HashMap::new();
        for c in clients.iter_mut().filter(|c|c.room_id==room_id){
            let base=base_plans.entry(c.budget_kbps).or_insert_with(||
                allocate(&parts,&Subscriber{id:0,budget_kbps:c.budget_kbps,spotlight:None,audio_only:false}));
            let individual;
            let plan:&Plan=if base.decisions.iter().any(|d|d.origin==c.id){
                individual=allocate(&parts,&Subscriber{id:c.id,budget_kbps:c.budget_kbps,spotlight:None,audio_only:false});
                &individual
            } else { base };
            // compare before rebuilding: steady-state ticks allocate
            // no per-client HashMap at all
            let unchanged=c.plan.len()==plan.decisions.len() && plan.decisions.iter()
                .all(|d|c.plan.get(&(d.origin,d.channel))==Some(&d.layer));
            if !unchanged{
                c.plan=plan.decisions.iter()
                    .map(|d|((d.origin,d.channel),d.layer)).collect();
            }
            for (origin,layers) in &plan.demanded_layers{
                demanded_all.entry(*origin).or_default().extend(layers.iter().cloned());
            }
            if let Some(sp)=plan.active_speaker{
                if c.last_speaker!=Some(sp){
                    c.last_speaker=Some(sp);
                    c.send_control(&format!("{{\"type\":\"active_speaker\",\"id\":{sp}}}"));
                }
            }
        }
        // dynacast: tell publishers which layers to pause/resume.
        // Change detection is a 3-bit mask; the JSON is only built
        // when it actually changes (was: serde_json::json! + String
        // compare for every publisher every tick).
        for c in clients.iter_mut().filter(|c|c.room_id==room_id){
            let demanded=demanded_all.get(&c.id);
            let mask=demanded.map(|set|set.iter()
                .fold(0u8,|m,l|m|(1<<(*l as u8)))).unwrap_or(0);
            if mask!=c.demanded_mask{
                c.demanded_mask=mask;
                let empty=HashSet::new();
                let demanded=demanded.unwrap_or(&empty);
                let pause=dynacast_pause(demanded);
                let mut active:Vec<&str>=demanded.iter().map(|l|l.rid()).collect();
                active.sort_unstable();
                let msg=serde_json::json!({"type":"dynacast",
                    "active":active,
                    "pause":pause.iter().map(|l|l.rid()).collect::<Vec<_>>()}).to_string();
                c.send_control(&msg);
            }
            if let Some(demanded)=demanded{
                for l in demanded{
                    cascade.send(CascadeMsg::Demand{room:room.clone(),origin:c.id,channel:Channel::Video,layer:Some(*l)});
                }
            }
        }
    }
}
fn negotiate(c:&mut Client)->bool{
    if c.cid.is_none()||c.pending.is_some(){return false;}
    for t in &mut c.tracks_out{
        if let OutState::Open(m)=t.state{ if t.track_in.upgrade().is_none(){t.state=OutState::ToStop(m);} }
    }
    let mut change=c.rtc.sdp_api();
    for t in &mut c.tracks_out{
        match t.state{
            OutState::ToOpen=>if let Some(ti)=t.track_in.upgrade(){
                // stream id encodes origin+channel for client UI tiles
                let sid=format!("p{}-{}",ti.origin,ti.channel.name());
                let mid=change.add_media(ti.kind,Direction::SendOnly,Some(sid),None,None);
                t.state=OutState::Negotiating(mid);
            },
            OutState::ToStop(mid)=>{change.stop_media(mid);t.state=OutState::NegotiatingStop(mid);}
            _=>{}
        }
    }
    if !change.has_changes(){return false;}
    let Some((offer,pending))=change.apply() else{return false};
    if let Ok(s)=serde_json::to_string(&offer){c.send_control(&s);}
    c.pending=Some(pending);
    true
}
fn handle_event(c:&mut Client,e:Event)->Option<Prop>{
    match e{
        Event::IceConnectionStateChange(IceConnectionState::Disconnected)=>{c.rtc.disconnect();None}
        Event::MediaAdded(m)=>{
            let channel=match m.kind{
                MediaKind::Audio=>Channel::Audio,
                MediaKind::Video=>{
                    // publish_kinds queue distinguishes camera vs screen
                    let mut found=Channel::Video;
                    let mut rest=VecDeque::new();
                    while let Some(k)=c.publish_kinds.pop_front(){
                        if k!=Channel::Audio{found=k;break;} rest.push_back(k);
                    }
                    rest.extend(c.publish_kinds.drain(..)); c.publish_kinds=rest;
                    found
                }
            };
            if m.kind==MediaKind::Audio{
                c.publish_kinds.retain(|k|*k!=Channel::Audio);
            }
            let ti=Arc::new(TrackIn{origin:c.id,mid:m.mid,kind:m.kind,channel});
            let weak=Arc::downgrade(&ti);
            c.tracks_in.push(TrackInEntry{id:ti});
            Some(Prop::TrackOpen(c.id,c.room_id,weak))
        }
        Event::MediaData(data)=>{
            METRICS.frames_in.fetch_add(1,Ordering::Relaxed);
            let channel=c.tracks_in.iter().find(|t|t.id.mid==data.mid).map(|t|t.id.channel)?;
            // dedup by seq range start per mid+rid (Copy key, no
            // per-frame String allocation in the hot path)
            let seq=**data.seq_range.start();
            if !c.dedup.entry((data.mid,data.rid)).or_default().check(seq){
                METRICS.dropped_dup.fetch_add(1,Ordering::Relaxed); return None;
            }
            if channel==Channel::Audio{
                if let Some(l)=data.ext_vals.audio_level{ c.audio_level=l as i32; }
                if data.ext_vals.voice_activity==Some(true)||c.audio_level>-50{ c.last_spoke=Instant::now(); }
            }
            if !data.contiguous{
                // loss: PLI via propagate path throttled in propagate()
                if let Some(mut w)=c.rtc.writer(data.mid){
                    let _=w.request_keyframe(data.rid,KeyframeRequestKind::Fir);
                }
            }
            Some(Prop::Media(c.id,c.room_id,Arc::new(data),channel))
        }
        Event::KeyframeRequest(req)=>{
            let t=c.tracks_out.iter().find(|t|t.mid()==Some(req.mid))?;
            let ti=t.track_in.upgrade()?;
            Some(Prop::Keyframe(c.id,req,ti.origin,ti.mid))
        }
        Event::ChannelOpen(cid,_)=>{c.cid=Some(cid);None}
        Event::ChannelData(d)=>{handle_channel(c,&d.data);None}
        _=>None,
    }
}
fn handle_channel(c:&mut Client,data:&[u8]){
    if let Ok(answer)=serde_json::from_slice::<SdpAnswer>(data){
        if let Some(pending)=c.pending.take(){
            let _=c.rtc.sdp_api().accept_answer(pending,answer);
            for t in &mut c.tracks_out{
                if let OutState::Negotiating(m)=t.state{t.state=OutState::Open(m);}
            }
            c.tracks_out.retain(|t|!matches!(t.state,OutState::NegotiatingStop(_)));
            c.rebuild_track_idx(); // retain shifted indices
        }
        return;
    }
    if let Ok(offer)=serde_json::from_slice::<SdpOffer>(data){
        if let Ok(answer)=c.rtc.sdp_api().accept_offer(offer){
            for t in &mut c.tracks_out{
                match t.state{OutState::Negotiating(_)=>t.state=OutState::ToOpen,
                    OutState::NegotiatingStop(m)=>t.state=OutState::ToStop(m),_=>{}}
            }
            if let Ok(s)=serde_json::to_string(&answer){c.send_control(&s);}
        }
        return;
    }
    if let Ok(v)=serde_json::from_slice::<serde_json::Value>(data){
        match v["type"].as_str().unwrap_or(""){
            "publish"=>{ // next video m-line is screen/camera
                let ch=if v["kind"]=="screen"{Channel::Screen}else{Channel::Video};
                c.publish_kinds.push_back(ch);
            }
            "weak"=>{ // weak-network simulator / measured budget
                let kbps=v["budget_kbps"].as_u64().unwrap_or(4000) as u32;
                c.budget_kbps=kbps.clamp(30,20000);
                c.pacer.set_rate_kbps(c.budget_kbps.max(100));
            }
            "state"=>{ c.muted=v["muted"].as_bool().unwrap_or(false);
                       c.camera_off=v["camera_off"].as_bool().unwrap_or(false); }
            _=>{}
        }
    }
}
fn propagate(p:Prop,clients:&mut [Client],pli:&mut PliCoalescer){
    match p{
        Prop::TrackOpen(origin,room_id,weak)=>{
            for c in clients.iter_mut().filter(|c|c.room_id==room_id&&c.id!=origin){
                c.push_track_out(weak.clone());
            }
        }
        Prop::Media(origin,room_id,data,channel)=>{
            for c in clients.iter_mut().filter(|c|c.room_id==room_id&&c.id!=origin){
                forward(c,origin,&data,channel,pli);
            }
        }
        Prop::Keyframe(_from,req,origin,mid_in)=>{
            // PLI coalescing: 1 per source+layer per 500ms
            let layer=req.rid.as_ref().and_then(|r|Layer::from_rid(r)).unwrap_or(Layer::High);
            if !pli.allow(origin,layer,Instant::now()){
                METRICS.pli_suppressed.fetch_add(1,Ordering::Relaxed); return;
            }
            METRICS.pli_sent.fetch_add(1,Ordering::Relaxed);
            if let Some(c)=clients.iter_mut().find(|c|c.id==origin){
                c.dirty=true;
                if let Some(mut w)=c.rtc.writer(mid_in){ let _=w.request_keyframe(req.rid,req.kind); }
            }
        }
    }
}
fn forward(c:&mut Client,origin:u64,data:&Arc<MediaData>,channel:Channel,pli:&mut PliCoalescer){
    // policy: allocator plan decides; audio protected, video droppable
    let Some(want_layer)=c.plan.get(&(origin,channel)).cloned() else{
        // no plan yet (first 250ms): allow audio+screen, low video only
        if channel==Channel::Video && data.rid.as_deref()!=Some("l")
            && data.rid.is_some(){ METRICS.dropped_policy.fetch_add(1,Ordering::Relaxed); return; }
        return forward_now(c,origin,data,channel,None,pli);
    };
    if channel==Channel::Video{
        let Some(want)=want_layer else{ METRICS.dropped_policy.fetch_add(1,Ordering::Relaxed); return; };
        let rid_layer=data.rid.as_ref().and_then(|r|Layer::from_rid(r));
        if let Some(rl)=rid_layer{ if rl!=want{ return; } } // one-layer-only dedup
    }
    if channel==Channel::Video{
        // record allocator's desired layer; write_frame promotes it only
        // on a keyframe (pending_layer), old layer keeps flowing meanwhile
        if let Some(t)=c.track_out_mut(origin,channel){
            if t.current_layer!=want_layer{ t.pending_layer=want_layer; }
        }
    }
    // priority pacing queue: audio immediate drain, video bounded/stale-dropped
    c.pacer.push(channel,(origin,channel,data.clone()));
    drain_pacer(c);
    let _=pli;
}
fn drain_pacer(c:&mut Client){
    // audio > screen > video; stale video dropped inside Pacer (no freeze)
    let before=c.pacer.dropped_stale;
    while let Some((origin,channel,data))=c.pacer.pop_ready(1200){
        write_frame(c,origin,&data,channel);
        if channel!=Channel::Audio{break;} // pace non-audio one per tick burst
    }
    let dropped=c.pacer.dropped_stale-before;
    if dropped>0{METRICS.dropped_stale.fetch_add(dropped,Ordering::Relaxed);}
}
fn forward_now(c:&mut Client,origin:u64,data:&Arc<MediaData>,channel:Channel,
               _want:Option<Layer>,_pli:&mut PliCoalescer){
    write_frame(c,origin,data,channel);
}
fn write_frame(c:&mut Client,origin:u64,data:&Arc<MediaData>,channel:Channel){
    let Some(mid)=c.track_out(origin,channel).and_then(|t|t.mid()) else{return};
    // keyframe-gated layer switch
    if channel==Channel::Video{
        if let Some(rl)=data.rid.as_ref().and_then(|r|Layer::from_rid(r)){
            let Some(t)=c.tracks_out.iter_mut().find(|t|t.mid()==Some(mid)) else{return};
            match t.current_layer{
                None=>{ if !data.is_keyframe() && data.rid.is_some(){return;}
                    t.current_layer=Some(rl); t.pending_layer=None; }
                Some(cur) if cur!=rl=>{
                    // only the allocator's pending layer may replace current,
                    // and only at its keyframe; anything else is dropped
                    if t.pending_layer!=Some(rl) || !data.is_keyframe(){return;}
                    t.current_layer=Some(rl); t.pending_layer=None;
                    c.seq_rw.map(**data.seq_range.start(),true);
                }
                _=>{ t.pending_layer=None; }
            }
        }
    }
    let Some(writer)=c.rtc.writer(mid) else{return};
    let Some(pt)=writer.match_params(data.params) else{return};
    // shared Arc frame: one decrypt upstream, clone only at write (encrypt per viewer)
    if writer.write(pt,data.network_time,data.time,data.data.clone()).is_ok(){
        c.dirty=true; // queued transmit: poll this client this iteration
        METRICS.frames_fwd.fetch_add(1,Ordering::Relaxed);
        match channel{Channel::Audio=>METRICS.audio_fwd.fetch_add(1,Ordering::Relaxed),
            Channel::Video=>METRICS.video_fwd.fetch_add(1,Ordering::Relaxed),
            Channel::Screen=>METRICS.screen_fwd.fetch_add(1,Ordering::Relaxed)};
    }
}

// ICE servers for browsers: STUN always, TURN when configured.
// Env: STUN_URLS, TURN_URLS (comma lists), TURN_USERNAME, TURN_CREDENTIAL.
// The tunnel (trycloudflare) carries HTTPS/signaling only; media is UDP
// direct to PUBLIC_IP:UDP_PORT, so hotspot/strict-NAT peers need TURN relay.
fn env_flag(k:&str)->bool{
    matches!(std::env::var(k).unwrap_or_default().trim().to_ascii_lowercase().as_str(),
        "1"|"true"|"yes"|"on")
}
struct AutoTurn{urls:Vec<String>,username:String,credential:String}
fn ice_config(auto:Option<&AutoTurn>)->serde_json::Value{
    let list=|k:&str|std::env::var(k).unwrap_or_default()
        .split(',').map(|x|x.trim().to_string()).filter(|x|!x.is_empty()).collect::<Vec<_>>();
    let mut stun=list("STUN_URLS");
    if stun.is_empty(){stun.push("stun:stun.l.google.com:19302".into());
        stun.push("stun:stun1.l.google.com:19302".into());}
    let turn=list("TURN_URLS");
    let mut servers=vec![serde_json::json!({"urls":stun})];
    let mut turn_configured=false;
    if !turn.is_empty(){ // explicit env TURN always wins over auto-launch
        turn_configured=true;
        servers.push(serde_json::json!({"urls":turn,
            "username":std::env::var("TURN_USERNAME").unwrap_or_default(),
            "credential":std::env::var("TURN_CREDENTIAL").unwrap_or_default()}));
    } else if let Some(a)=auto{
        turn_configured=true;
        servers.push(serde_json::json!({"urls":a.urls,
            "username":a.username,"credential":a.credential}));
    }
    serde_json::json!({"iceServers":servers,"turn_configured":turn_configured,
        "turn_auto":auto.is_some()&&turn.is_empty()})
}

// ---------- one-command TURN ----------
// Embedded-TURN evaluation (2026-12-20): `cargo search turn` shows the
// webrtc-rs `turn` crate (0.17.4, maintained, pure Rust). It is a real
// option, but embedding it means owning its Server/AuthHandler/
// RelayAddressGenerator API, its own UDP+TCP listeners, credential
// checking and allocation/relay lifecycle inside this process - a heavy,
// churn-prone API surface next to the str0m SFU, with real breakage risk
// for a learning build. coturn is the battle-tested TURN server, so
// instead meet-server auto-launches it as a subprocess when TURN_URLS is
// unset and a coturn/turnserver binary is on PATH: one command still
// gets TURN, and the SFU process stays simple. MEET_NO_TURN=1 disables.
fn find_in_path(name:&str)->Option<std::path::PathBuf>{
    let path=std::env::var_os("PATH")?;
    std::env::split_paths(&path).map(|d|d.join(name)).find(|c|c.is_file())
}
fn launch_coturn(public_ip:&str)
    ->Option<(std::process::Child,std::path::PathBuf,AutoTurn)>{
    let Some(bin)=find_in_path("coturn").or_else(||find_in_path("turnserver")) else{
        println!("WARNING: no TURN_URLS set and no coturn/turnserver binary on PATH - \
            running STUN/direct only, ICE will fail for hotspot/strict-NAT peers \
            (install coturn for one-command TURN, or set TURN_URLS; see README).");
        return None;
    };
    let username=std::env::var("TURN_USERNAME").ok().filter(|v|!v.is_empty())
        .unwrap_or_else(||"meet".into());
    let credential=std::env::var("TURN_CREDENTIAL").ok().filter(|v|!v.is_empty())
        .unwrap_or_else(||token()[..24].to_string());
    let conf=std::env::temp_dir().join(format!("meet-coturn-{}.conf",std::process::id()));
    // No denied-peer-ip private ranges here: on a LAN/hotspot the SFU
    // candidate itself is a private address the relay must reach.
    let body=format!("listening-port=3478\nexternal-ip={public_ip}\nrealm=meet\n\
        server-name=meet\nlt-cred-mech\nuser={username}:{credential}\nfingerprint\n\
        min-port=49152\nmax-port=49200\nno-cli\nno-tlsv1\nno-tlsv1_1\n");
    if std::fs::write(&conf,&body).is_err(){
        println!("WARNING: could not write coturn config {} - running STUN/direct only.",
            conf.display());
        return None;
    }
    #[cfg(unix)]{ // config contains the TURN password
        use std::os::unix::fs::PermissionsExt;
        let _=std::fs::set_permissions(&conf,std::fs::Permissions::from_mode(0o600));
    }
    match std::process::Command::new(&bin).arg("-c").arg(&conf).spawn(){
        Ok(mut child)=>{
            std::thread::sleep(Duration::from_millis(300));
            if let Ok(Some(status))=child.try_wait(){
                println!("WARNING: coturn exited immediately ({status}) - running STUN/direct only. \
                    Is UDP/TCP 3478 already in use?");
                let _=std::fs::remove_file(&conf);
                return None;
            }
            println!("TURN auto-launched coturn ({}) on {public_ip}:3478 (udp+tcp), \
                user={username}, relay ports 49152-49200; credentials served via /config. \
                Set MEET_NO_TURN=1 to disable.",bin.display());
            let auto=AutoTurn{
                urls:vec![format!("turn:{public_ip}:3478?transport=udp"),
                          format!("turn:{public_ip}:3478?transport=tcp")],
                username,credential};
            Some((child,conf,auto))
        }
        Err(e)=>{
            println!("WARNING: could not launch coturn ({e}) - running STUN/direct only.");
            let _=std::fs::remove_file(&conf);
            None
        }
    }
}

// ---------- optional self-signed HTTPS (MEET_HTTPS=1) ----------
// Phone cameras need a secure context; a self-signed cert on the LAN IP
// gives that after the browser warning is accepted once. axum-server
// 0.9 (tls-rustls, aws-lc-rs) serves the axum 0.8 router; rcgen mints
// the cert. (0.8 lacked the ring feature; 0.9 + aws-lc-rs also avoids
// rustls' deprecated ring provider and matches str0m's crypto.)
async fn https_config(public_ip:&str)->Option<axum_server::tls_rustls::RustlsConfig>{
    // rustls needs a process-default crypto provider (aws-lc-rs, as str0m uses).
    let _=rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut sans=vec!["localhost".to_string(),"127.0.0.1".to_string()];
    if !sans.contains(&public_ip.to_string()){sans.push(public_ip.to_string());}
    let certified=match rcgen::generate_simple_self_signed(sans){
        Ok(c)=>c,
        Err(e)=>{println!("WARNING: MEET_HTTPS set but cert generation failed ({e}) - HTTPS not enabled.");return None;}
    };
    match axum_server::tls_rustls::RustlsConfig::from_der(
        vec![certified.cert.der().to_vec()],
        certified.signing_key.serialize_der()).await{
        Ok(cfg)=>Some(cfg),
        Err(e)=>{println!("WARNING: MEET_HTTPS set but TLS config failed ({e}) - HTTPS not enabled.");None}
    }
}
async fn get_config(State(app):State<App>)->impl IntoResponse{
    ([(header::CONTENT_TYPE,"application/json")],app.ice.clone())
}

/// Dist dir resolved once (was: env read + exists() stats per request).
fn dist_dir()->Option<&'static std::path::Path>{
    static DIST:std::sync::OnceLock<Option<std::path::PathBuf>>=std::sync::OnceLock::new();
    DIST.get_or_init(||{
        let cands=[std::env::var("MEET_DIST").unwrap_or_default(),
            "frontend/dist".into(),"../frontend/dist".into(),"../../frontend/dist".into()];
        cands.into_iter().map(std::path::PathBuf::from)
            .find(|p|p.join("index.html").exists())
    }).as_deref()
}
/// Bounded static-file cache: the Vue bundle (~117KB total) is read
/// from disk once. Values are Bytes (refcounted): serving is a
/// pointer clone, not a 105KB memcpy per page load as before.
/// Each entry also carries an ETag and, when a pre-gzipped sibling
/// (`file.gz`, generated at packaging time — no compression dep or
/// per-request CPU) exists, the gzip variant: JS 105KB -> ~40KB on
/// the wire, CSS 12KB -> ~3KB. After a frontend rebuild the hashed
/// filenames change, so a stale .gz simply is not found and the
/// identity body is served; regenerate with `gzip -9 -k dist/assets/*`.
#[derive(Clone)]
struct CachedFile{bytes:Bytes,gz:Option<Bytes>,etag:String}
fn static_cache()->&'static Mutex<HashMap<String,CachedFile>>{
    static CACHE:std::sync::OnceLock<Mutex<HashMap<String,CachedFile>>>=std::sync::OnceLock::new();
    CACHE.get_or_init(||Mutex::new(HashMap::new()))
}
fn cached_read(file:&std::path::Path)->Option<CachedFile>{
    let key=file.to_string_lossy().into_owned();
    if let Some(f)=static_cache().lock().unwrap_or_else(|e|e.into_inner()).get(&key){
        return Some(f.clone());
    }
    let raw=std::fs::read(file).ok()?;
    // FNV-1a etag, computed once at cache fill
    let mut h:u64=0xcbf29ce484222325;
    for b in &raw{ h^=*b as u64; h=h.wrapping_mul(0x100000001b3); }
    let gz=std::fs::read(file.with_extension(
        format!("{}.gz",file.extension().and_then(|e|e.to_str()).unwrap_or(""))))
        .ok().filter(|g|g.len()<raw.len()).map(Bytes::from);
    let entry=CachedFile{bytes:Bytes::from(raw),gz,
        etag:format!("\"{h:016x}\"")};
    if entry.bytes.len()<=2*1024*1024{
        let mut c=static_cache().lock().unwrap_or_else(|e|e.into_inner());
        if c.len()<16{ c.insert(key,entry.clone()); }
    }
    Some(entry)
}
fn serve_cached(headers:&HeaderMap,f:CachedFile,mime:&'static str,
                cache_control:&'static str)->axum::response::Response{
    let inm=headers.get(header::IF_NONE_MATCH)
        .and_then(|v|v.to_str().ok()).unwrap_or("");
    if inm==f.etag{
        return (StatusCode::NOT_MODIFIED,
            [(header::ETAG,f.etag),(header::CACHE_CONTROL,cache_control.to_string())])
            .into_response();
    }
    let accept_gz=headers.get(header::ACCEPT_ENCODING)
        .and_then(|v|v.to_str().ok()).map(|v|v.contains("gzip")).unwrap_or(false);
    let mut resp=match (accept_gz,f.gz){
        (true,Some(gz))=>([(header::CONTENT_TYPE,mime.to_string()),
            (header::CONTENT_ENCODING,"gzip".to_string())],gz).into_response(),
        _=>([(header::CONTENT_TYPE,mime.to_string())],f.bytes).into_response(),
    };
    let h=resp.headers_mut();
    h.insert(header::ETAG,f.etag.parse().unwrap());
    h.insert(header::CACHE_CONTROL,cache_control.parse().unwrap());
    h.insert(header::VARY,"Accept-Encoding".parse().unwrap());
    resp
}
async fn serve_index(headers:HeaderMap)->impl IntoResponse{
    if let Some(d)=dist_dir(){
        if let Some(f)=cached_read(&d.join("index.html")){
            // no-cache = revalidate with ETag (304 when unchanged),
            // so a rebuilt bundle is picked up immediately
            return serve_cached(&headers,f,"text/html; charset=utf-8","no-cache");
        }
    }
    Html(include_str!("../client.html").to_string()).into_response() // embedded fallback
}
async fn serve_asset(headers:HeaderMap,Path(path):Path<String>)->impl IntoResponse{
    let Some(d)=dist_dir() else{return (StatusCode::NOT_FOUND,"no dist").into_response()};
    if path.contains(".."){return (StatusCode::BAD_REQUEST,"bad path").into_response();}
    let file=d.join("assets").join(&path);
    match cached_read(&file){
        Some(f)=>{
            let mime=if path.ends_with(".js"){"text/javascript"}
                else if path.ends_with(".css"){"text/css"}else{"application/octet-stream"};
            // hashed filenames: immutable, cache for a year
            serve_cached(&headers,f,mime,"public, max-age=31536000, immutable")
        }
        None=>(StatusCode::NOT_FOUND,"not found").into_response()
    }
}
async fn get_metrics(State(app):State<App>,headers:HeaderMap)->impl IntoResponse{
    if let Some(want)=&app.limits.metrics_token{
        let given=headers.get("x-metrics-token").and_then(|v|v.to_str().ok()).unwrap_or("");
        if !token_eq(given,want){
            return (StatusCode::UNAUTHORIZED,"metrics token required").into_response();
        }
    }
    ([(header::CONTENT_TYPE,"text/plain")],
        METRICS.render(PARTICIPANTS.iter()
            .map(|a|a.load(Ordering::Relaxed)).sum())).into_response()
}
fn main(){
    tune_allocator(); // before any worker threads spawn arenas
    let limits=Limits::from_env();
    // Bounded tokio workers (signaling/HTTP only; SFU is its own
    // thread): default tokio spawns one worker per core, each with
    // stack + malloc arena. 2-4 is plenty for signaling and keeps
    // RSS predictable on 4-8 vCPU. 2MB stacks (default 8MB virtual).
    let runtime=tokio::runtime::Builder::new_multi_thread()
        .worker_threads(limits.worker_threads)
        .thread_stack_size(2*1024*1024)
        .enable_all().build().expect("tokio runtime");
    runtime.block_on(run(limits));
}
async fn run(limits:Limits){
    str0m::crypto::from_feature_flags().install_process_default();
    if let Err(e)=limits.check_prod_secrets(){
        eprintln!("refusing to start: {e}"); std::process::exit(2);
    }
    let http_port:u16=std::env::var("PORT").ok().and_then(|v|v.parse().ok()).unwrap_or(3000);
    let udp_port:u16=std::env::var("UDP_PORT").ok().and_then(|v|v.parse().ok()).unwrap_or(40000);
    let public_ip=std::env::var("PUBLIC_IP").unwrap_or_else(|_|{
        // auto-detect LAN IP so phone/laptop on same Wi-Fi can join
        std::net::UdpSocket::bind("0.0.0.0:0")
            .and_then(|s|{s.connect("8.8.8.8:80")?;s.local_addr()})
            .map(|a|a.ip().to_string())
            .unwrap_or_else(|_|"127.0.0.1".into())
    });
    // PUBLIC_IP must be a plain IP (it becomes the ICE host candidate)
    let public_ip_parsed:std::net::IpAddr=match public_ip.parse(){
        Ok(ip)=>ip,
        Err(_)=>{eprintln!("PUBLIC_IP={public_ip:?} is not a valid IP address");std::process::exit(2);}
    };
    // SFU sharding by room: MEET_SFU_SHARDS threads (default
    // min(cores,4), clamp 1..=8), shard i on UDP_PORT+i. Firewall
    // must open that small UDP range. If a later shard port is
    // taken, degrade to fewer shards with a warning instead of
    // refusing to start; only shard 0 failing is fatal.
    let cores=std::thread::available_parallelism().map(|n|n.get()).unwrap_or(1);
    let want_shards=sfu_shard_count(
        std::env::var("MEET_SFU_SHARDS").ok().as_deref(),cores);
    let low_ram=limits.low_ram;
    let mut shards:Vec<SfuShard>=vec![];
    for i in 0..want_shards{
        let port=match udp_port.checked_add(i as u16){
            Some(p)=>p,
            None=>{println!("WARNING: UDP port range overflow at shard {i} - using {} shard(s).",shards.len());break;}
        };
        let socket=match UdpSocket::bind(("0.0.0.0",port)){
            Ok(s)=>s,
            Err(e) if i==0=>{
                eprintln!("cannot bind UDP {port}: {e} (already in use?)");
                std::process::exit(1);}
            Err(e)=>{
                println!("WARNING: cannot bind UDP {port} for SFU shard {i} ({e}) -                     continuing with {} shard(s). Free the port or set MEET_SFU_SHARDS=1.",
                    shards.len());
                break;}
        };
        batch_io::tune_socket(&socket,low_ram);
        let (tx,rx)=mpsc::channel::<SfuMsg>();
        std::thread::Builder::new().name(format!("sfu-shard-{i}"))
            .spawn(move||sfu_loop(i,socket,rx,low_ram))
            .expect("spawn sfu shard thread");
        shards.push(SfuShard{tx,
            udp_addr:SocketAddr::new(public_ip_parsed,port),
            rooms:Arc::new(AtomicU64::new(0))});
    }
    SFU_SHARDS.store(shards.len() as u64,Ordering::Relaxed);
    let udp_first=shards[0].udp_addr;
    let udp_last=shards[shards.len()-1].udp_addr;
    println!("sfu shards: {} thread(s), udp {}..={} (MEET_SFU_SHARDS;         open this UDP range in the firewall)",
        shards.len(),udp_first.port(),udp_last.port());
    let shards=Arc::new(shards);
    // TURN: explicit TURN_URLS wins; else auto-launch coturn if present;
    // MEET_NO_TURN=1 opts out. Child is killed on shutdown below.
    let mut coturn:Option<(std::process::Child,std::path::PathBuf)>=None;
    let mut auto_turn:Option<AutoTurn>=None;
    if !std::env::var("TURN_URLS").unwrap_or_default().trim().is_empty(){
        println!("TURN configured: {}",std::env::var("TURN_URLS").unwrap_or_default());
    } else if env_flag("MEET_NO_TURN"){
        println!("TURN auto-launch disabled (MEET_NO_TURN=1) - STUN/direct only.");
    } else if let Some((child,conf,auto))=launch_coturn(&public_ip){
        coturn=Some((child,conf)); auto_turn=Some(auto);
    }
    let ice=Bytes::from(ice_config(auto_turn.as_ref()).to_string());
    let guard=Guard{limiter:Arc::new(RateLimiter::default()),limits:limits.clone()};
    let app=App{lobby:Arc::new(Mutex::new(Lobby::default())),shards,ice,limits};
    println!("limits: max {} meetings, {} participants/room{} (MEET_MAX_ROOMS / MEET_MAX_PARTICIPANTS)",
        app.limits.max_rooms,app.limits.max_participants,
        if app.limits.low_ram{" [MEET_LOW_RAM]"}else{""});
    tokio::spawn(fanout_flusher(app.clone()));
    let router=Router::new()
        .route("/",get(serve_index))
        .route("/room/{code}",get(|headers:HeaderMap,Path(_c):Path<String>|serve_index(headers)))
        .route("/assets/{*path}",get(serve_asset))
        .route("/rooms",post(create_room).get(list_rooms))
        .route("/rooms/{code}",get(get_room).delete(delete_room))
        .route("/join",post(join))
        .route("/signal",get(signal_ws))
        .route("/config",get(get_config))
        .route("/health",get(||async{"ok"}))
        .route("/metrics",get(get_metrics))
        .layer(DefaultBodyLimit::max(256*1024)) // SDP offers are ~10KB
        .layer(middleware::from_fn_with_state(guard,security::guard))
        .with_state(app);
    let listener=match tokio::net::TcpListener::bind(("0.0.0.0",http_port)).await{
        Ok(l)=>l,
        Err(e)=>{eprintln!("cannot bind TCP {http_port}: {e} (already in use?)");std::process::exit(1);}
    };
    println!("meet-v1 http://{public_ip}:{http_port}  udp {udp_first}..={udp_last}");
    println!("laptop: http://127.0.0.1:{http_port}   phone (same Wi-Fi): http://{public_ip}:{http_port}");
    // Optional HTTPS alongside HTTP (same router): MEET_HTTPS=1,
    // HTTPS_PORT default 3443, self-signed for localhost + PUBLIC_IP.
    let https_port:u16=std::env::var("HTTPS_PORT").ok().and_then(|v|v.parse().ok()).unwrap_or(3443);
    let https_cfg=if env_flag("MEET_HTTPS"){https_config(&public_ip).await}else{None};
    if https_cfg.is_some(){
        println!("https://{public_ip}:{https_port}  (self-signed: accept the browser \
            warning once - that secure context is what unlocks the phone camera)");
    } else {
        println!("note: phone camera needs HTTPS - set MEET_HTTPS=1 for self-signed \
            https://{public_ip}:{https_port}, or use a tunnel (cloudflared/ngrok); see README");
    }
    let https_addr=SocketAddr::from(([0,0,0,0],https_port));
    let http_router=router.clone();
    // TCP_NODELAY on every accepted socket: signaling frames are
    // small and latency-sensitive; Nagle + delayed ACK can otherwise
    // add up to ~40ms to knock/accept/chat on some stacks.
    let listener=listener.tap_io(|stream|{ let _=stream.set_nodelay(true); });
    let http=async move{
        if let Err(e)=axum::serve(listener,
            http_router.into_make_service_with_connect_info::<SocketAddr>()).await{
            eprintln!("http server error: {e}");
        }
    };
    let https=async move{
        match https_cfg{
            Some(cfg)=>{
                if let Err(e)=axum_server::bind_rustls(https_addr,cfg)
                    .serve(router.into_make_service_with_connect_info::<SocketAddr>()).await{
                    eprintln!("https server error: {e}");
                }
            }
            None=>std::future::pending::<()>().await,
        }
    };
    tokio::select!{
        _=http=>{},
        _=https=>{},
        _=shutdown_signal()=>{println!("\nshutting down...");}
    }
    if let Some((mut child,conf))=coturn{ // best-effort coturn cleanup
        let _=child.kill(); let _=child.wait(); let _=std::fs::remove_file(conf);
    }
}
// Ctrl-C everywhere, plus SIGTERM on unix (docker/systemd stop), so the
// auto-launched coturn child gets killed instead of orphaned.
async fn shutdown_signal(){
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal,SignalKind};
        match signal(SignalKind::terminate()){
            Ok(mut term)=>{ tokio::select!{
                _=tokio::signal::ctrl_c()=>{},
                _=term.recv()=>{},
            } }
            Err(_)=>{ let _=tokio::signal::ctrl_c().await; }
        }
    }
    #[cfg(not(unix))]
    { let _=tokio::signal::ctrl_c().await; }
}

#[cfg(test)]
mod shard_tests{
    use super::{least_loaded,sfu_shard_count};
    #[test] fn pick_least_loaded_shard(){
        assert_eq!(least_loaded(&[0,0,0,0]),0);
        assert_eq!(least_loaded(&[3,1,2,1]),1); // tie -> lowest index
        assert_eq!(least_loaded(&[5]),0);
        assert_eq!(least_loaded(&[]),0);
        // 10 rooms over 4 shards round-robin by load: 3,3,2,2
        let mut loads=[0u64;4];
        for _ in 0..10{ loads[least_loaded(&loads)]+=1; }
        assert_eq!(loads,[3,3,2,2]);
    }
    #[test] fn shard_count_env_rules(){
        assert_eq!(sfu_shard_count(None,8),4);      // default min(cores,4)
        assert_eq!(sfu_shard_count(None,2),2);
        assert_eq!(sfu_shard_count(None,0),1);
        assert_eq!(sfu_shard_count(Some("1"),8),1); // single-shard fallback
        assert_eq!(sfu_shard_count(Some("8"),4),8);
        assert_eq!(sfu_shard_count(Some("99"),4),8); // clamped
        assert_eq!(sfu_shard_count(Some("0"),4),1);
        assert_eq!(sfu_shard_count(Some("junk"),8),4);
    }
}
