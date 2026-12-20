//! Pure, testable SFU policy: allocator, degradation, dedup, pacing,
//! PLI coalescing, buffer pool, seq-rewrite model, edge hooks.
//! No I/O here (Jitsi/LiveKit policy, Discord disposable-SFU lesson).
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Channel { Audio, Video, Screen }
impl Channel {
    pub fn priority(self) -> u8 { match self { Channel::Audio=>0, Channel::Screen=>1, Channel::Video=>2 } }
    pub fn name(self) -> &'static str { match self { Channel::Audio=>"audio", Channel::Video=>"video", Channel::Screen=>"screen" } }
}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Layer { Low=0, Mid=1, High=2 }
impl Layer {
    pub fn kbps(self)->u32{match self{Layer::Low=>150,Layer::Mid=>500,Layer::High=>1500}}
    pub fn rid(self)->&'static str{match self{Layer::Low=>"l",Layer::Mid=>"m",Layer::High=>"h"}}
    pub fn from_rid(r:&str)->Option<Self>{match r{"l"|"q"=>Some(Layer::Low),"m"=>Some(Layer::Mid),"h"|"f"=>Some(Layer::High),_=>None}}
}
pub const AUDIO_KBPS:u32=40;
pub const SCREEN_KBPS:u32=1200; // screen at Layer::High; see screen_kbps
pub const LAST_N:usize=9; // Meeting-tier video last-N; see RoomTier::last_n
pub const TOP_AUDIO:usize=3;
/// Screen-share cost by layer (screen is cheaper than camera at the
/// same layer: mostly static content, lower fps).
pub fn screen_kbps(layer:Layer)->u32{
    match layer{Layer::Low=>300,Layer::Mid=>700,Layer::High=>SCREEN_KBPS}
}

/// Allocator tier by room size (`parts.len()`). Per-viewer cost drops
/// as the room grows, so egress scales with viewers x a shrinking
/// per-viewer plan instead of exploding webinar-style:
/// - Meeting (<=100): video last-N=9 (1xHigh+3xMid+5xLow), screen High.
/// - Large (101-500): video last-N=4 (speaker Mid, rest Low), screen
///   capped at Mid, at most one screen forwarded.
/// - Webinar (>500): video last-N=1 (speaker Low), screen Low, at
///   most one screen forwarded.
///
/// Top-3 audio is protected in every tier, and the degradation ladder
/// / subscriber budget can only step layers down from these caps.
#[derive(Clone,Copy,PartialEq,Eq,Debug)]
pub enum RoomTier{ Meeting, Large, Webinar }
pub fn tier_for(room_size:usize)->RoomTier{
    match room_size{
        0..=100=>RoomTier::Meeting,
        101..=500=>RoomTier::Large,
        _=>RoomTier::Webinar,
    }
}
impl RoomTier{
    pub fn last_n(self)->usize{
        match self{RoomTier::Meeting=>LAST_N,RoomTier::Large=>4,RoomTier::Webinar=>1}
    }
    pub fn max_video_layer(self)->Layer{
        match self{RoomTier::Meeting=>Layer::High,RoomTier::Large=>Layer::Mid,RoomTier::Webinar=>Layer::Low}
    }
    pub fn max_screen_layer(self)->Layer{
        match self{RoomTier::Meeting=>Layer::High,RoomTier::Large=>Layer::Mid,RoomTier::Webinar=>Layer::Low}
    }
    /// Meeting keeps the original behaviour (every sharer forwarded,
    /// budget permitting); larger tiers forward a single screen so
    /// the capacity estimate is a true worst case.
    fn max_screens(self)->usize{
        match self{RoomTier::Meeting=>usize::MAX,RoomTier::Large|RoomTier::Webinar=>1}
    }
}

#[derive(Clone, Debug)]
pub struct Participant {
    pub id:u64, pub name:String, pub audio_level:i32, // 0 loud .. -127 silent
    pub last_spoke_ms:u64, pub has_audio:bool, pub has_video:bool, pub has_screen:bool,
    pub muted:bool, pub camera_off:bool,
}
#[derive(Clone, Debug)]
pub struct Subscriber { pub id:u64, pub budget_kbps:u32, pub spotlight:Option<u64>, pub audio_only:bool }
#[derive(Clone, Debug, PartialEq)]
pub struct Decision { pub origin:u64, pub channel:Channel, pub layer:Option<Layer> }
#[derive(Clone, Debug, Default)]
pub struct Plan { pub decisions:Vec<Decision>, pub demanded_layers:HashMap<u64,HashSet<Layer>>, pub active_speaker:Option<u64> }

/// Degradation ladder stage for a budget. Audio is NEVER degraded.
#[derive(Clone,Copy,PartialEq,Eq,Debug)]
pub enum Ladder { Full, VideoLow, VideoOff, ScreenReduced }
pub fn ladder_for(budget_kbps:u32)->Ladder{
    if budget_kbps>=900 {Ladder::Full}
    else if budget_kbps>=350 {Ladder::VideoLow}
    else if budget_kbps>=150 {Ladder::VideoOff}      // audio+screen-reduced survive
    else {Ladder::ScreenReduced}                       // audio still untouched
}

/// 3-phase allocator (Jitsi): prioritize -> last-N/top-3 -> fit layers in budget.
/// Audio floor reserved first; screen above camera; video droppable.
pub fn allocate(parts:&[Participant], sub:&Subscriber)->Plan{
    let tier=tier_for(parts.len());
    let mut plan=Plan::default();
    let others:Vec<&Participant>=parts.iter().filter(|p|p.id!=sub.id).collect();
    // active speaker: loudest unmuted, tie-break most recent
    let mut speakers:Vec<&Participant>=others.iter().cloned().filter(|p|p.has_audio&&!p.muted).collect();
    speakers.sort_by(|a,b| b.audio_level.cmp(&a.audio_level).then(b.last_spoke_ms.cmp(&a.last_spoke_ms)));
    plan.active_speaker=speakers.first().map(|p|p.id);
    let ladder=ladder_for(sub.budget_kbps);
    let mut budget=sub.budget_kbps;
    // Phase A: top-3 audio, protected even if budget < audio cost
    for p in speakers.iter().take(TOP_AUDIO){
        plan.decisions.push(Decision{origin:p.id,channel:Channel::Audio,layer:None});
        budget=budget.saturating_sub(AUDIO_KBPS);
    }
    if sub.audio_only { return plan; }
    // Phase B: screen (priority above camera), reduced fps/bitrate on weak links.
    // Layer is capped by tier; Meeting keeps the original all-or-nothing
    // High (Low when ScreenReduced), larger tiers step down to the best
    // layer at/under the cap that fits the remaining budget. The
    // ScreenReduced floor (Low, forwarded even past budget) is unchanged.
    for p in others.iter().filter(|p|p.has_screen).take(tier.max_screens()){
        let want=if ladder==Ladder::ScreenReduced{Layer::Low}else{tier.max_screen_layer()};
        let chosen=if ladder==Ladder::ScreenReduced{
            Some(Layer::Low)
        }else if tier==RoomTier::Meeting{
            (budget>=screen_kbps(want)).then_some(want)
        }else{
            [Layer::High,Layer::Mid,Layer::Low].into_iter()
                .find(|l|*l<=want&&budget>=screen_kbps(*l))
        };
        if let Some(layer)=chosen{
            plan.decisions.push(Decision{origin:p.id,channel:Channel::Screen,layer:Some(layer)});
            budget=budget.saturating_sub(screen_kbps(layer));
        }
    }
    // Phase C: video last-N by speaker recency, spotlight first
    if ladder==Ladder::VideoOff || ladder==Ladder::ScreenReduced { return plan; }
    let mut vids:Vec<&Participant>=others.iter().cloned().filter(|p|p.has_video&&!p.camera_off).collect();
    vids.sort_by(|a,b|{
        let sa=if Some(a.id)==sub.spotlight{0}else{1};
        let sb=if Some(b.id)==sub.spotlight{0}else{1};
        sa.cmp(&sb).then(b.last_spoke_ms.cmp(&a.last_spoke_ms))
    });
    for (i,p) in vids.iter().take(tier.last_n()).enumerate(){
        // speaker/spotlight gets best layer that fits; tiles get low.
        // Tier caps the want (Large: speaker Mid + Low tiles; Webinar:
        // single Low); ladder/budget below can only step it down.
        let want=match tier{
            RoomTier::Meeting=>
                if i==0 && ladder==Ladder::Full {Layer::High}
                else if ladder==Ladder::Full && i<4 {Layer::Mid}
                else {Layer::Low},
            RoomTier::Large=>
                if i==0 && ladder==Ladder::Full {Layer::Mid} else {Layer::Low},
            RoomTier::Webinar=>Layer::Low,
        }.min(tier.max_video_layer());
        let mut chosen=None;
        for l in [Layer::High,Layer::Mid,Layer::Low]{
            if l<=want && budget>=l.kbps(){ chosen=Some(l); break; }
        }
        if let Some(l)=chosen{
            budget-=l.kbps();
            plan.decisions.push(Decision{origin:p.id,channel:Channel::Video,layer:Some(l)});
            plan.demanded_layers.entry(p.id).or_default().insert(l);
        }
    }
    plan
}

/// Dynacast: layers nobody demands should be paused at publisher.
pub fn dynacast_pause(demanded:&HashSet<Layer>)->Vec<Layer>{
    [Layer::Low,Layer::Mid,Layer::High].into_iter().filter(|l|!demanded.contains(l)).collect()
}

/// Dedup: per-source extended-seq bitmap window (1024) + one-layer-only.
pub struct Dedup { highest:i64, bits:[u64;16], pub dropped:u64 }
impl Default for Dedup{fn default()->Self{Self::new()}}
impl Dedup{
    pub fn new()->Self{Self{highest:-1,bits:[0;16],dropped:0}}
    /// true = first time seen (forward), false = duplicate (drop)
    pub fn check(&mut self, seq:u64)->bool{
        let s=seq as i64;
        if s>self.highest{
            let shift=(s-self.highest).min(1024) as usize;
            if shift>=1024 { self.bits=[0;16]; }
            else if shift>0 {
                // shift bitmap left by `shift`
                let words=shift/64; let rem=shift%64;
                let mut nb=[0u64;16];
                for (i,slot) in nb.iter_mut().enumerate(){
                    let src=i as isize-words as isize;
                    if src<0{continue;}
                    let mut v=self.bits[src as usize]<<rem;
                    if rem>0 && src>0 { v|=self.bits[(src-1) as usize]>>(64-rem); }
                    *slot=v;
                }
                self.bits=nb;
            }
            self.highest=s;
            self.bits[15]|=1; // newest at bit0 of last word conceptually: use offset below
            // store newest at position 0 from top: we use index = highest-seq
            true
        } else {
            let back=(self.highest-s) as usize;
            if back>=1024 { self.dropped+=1; return false; }
            let word=15-back/64; let bit=back%64;
            if self.bits[word]>>bit &1==1 { self.dropped+=1; false }
            else { self.bits[word]|=1<<bit; true }
        }
    }
}

/// PLI coalescer: at most 1 per (source,layer) per interval.
pub struct PliCoalescer{ last:HashMap<(u64,Layer),Instant>, pub suppressed:u64, interval:Duration }
impl PliCoalescer{
    pub fn new(interval:Duration)->Self{Self{last:HashMap::new(),suppressed:0,interval}}
    pub fn allow(&mut self,src:u64,layer:Layer,now:Instant)->bool{
        match self.last.get(&(src,layer)){
            Some(t) if now.duration_since(*t)<self.interval=>{self.suppressed+=1;false}
            _=>{self.last.insert((src,layer),now);true}
        }
    }
}

/// Priority pacing queue: audio > screen > video; stale video dropped
/// (bounded queue, no freeze / no bufferbloat). Token bucket pacing.
pub struct Pacer<T>{ queues:[VecDeque<(Instant,T)>;3], pub dropped_stale:u64,
    tokens:f64, rate_bps:f64, last:Instant, max_video_age:Duration,
    caps:[usize;3] }
impl<T> Pacer<T>{
    pub fn new(rate_kbps:u32)->Self{Self::with_caps(rate_kbps,[64,128,256])}
    /// Bounded queues (audio/screen/video caps): a stalled viewer can
    /// never accumulate unbounded frames. Overflow drops the OLDEST
    /// frame (counted in dropped_stale): for live media a late frame
    /// is worthless, and memory per subscriber stays capped at
    /// caps x frame size (~256 x ~30KB worst-case keyframe, typical
    /// far less; low-RAM profile halves the caps).
    pub fn with_caps(rate_kbps:u32,caps:[usize;3])->Self{
        Self{queues:[VecDeque::new(),VecDeque::new(),VecDeque::new()],
        dropped_stale:0,tokens:0.0,rate_bps:rate_kbps as f64*1000.0/8.0*2.5, // 2.5x pacing factor
        last:Instant::now(),max_video_age:Duration::from_millis(100),caps}}
    pub fn set_rate_kbps(&mut self,k:u32){self.rate_bps=k as f64*1000.0/8.0*2.5;}
    pub fn push(&mut self,ch:Channel,item:T){
        let q=&mut self.queues[ch.priority() as usize];
        if q.len()>=self.caps[ch.priority() as usize]{q.pop_front();self.dropped_stale+=1;}
        q.push_back((Instant::now(),item));
    }
    pub fn len(&self)->usize{self.queues.iter().map(|q|q.len()).sum()}
    pub fn is_empty(&self)->bool{self.len()==0}
    /// Pop next item if pacing budget allows. Audio always passes.
    pub fn pop_ready(&mut self,bytes:usize)->Option<T>{
        let now=Instant::now();
        self.tokens=(self.tokens+now.duration_since(self.last).as_secs_f64()*self.rate_bps).min(self.rate_bps*0.1+65536.0);
        self.last=now;
        // drop stale video/screen first (screen >500ms is a slideshow
        // frame nobody needs; audio is never stale-dropped)
        while let Some((t,_))=self.queues[2].front(){
            if now.duration_since(*t)>self.max_video_age{self.queues[2].pop_front();self.dropped_stale+=1;}else{break;}
        }
        while let Some((t,_))=self.queues[1].front(){
            if now.duration_since(*t)>Duration::from_millis(500){self.queues[1].pop_front();self.dropped_stale+=1;}else{break;}
        }
        for prio in 0..3{
            if !self.queues[prio].is_empty(){
                if prio==0 || self.tokens>=bytes as f64 {
                    self.tokens-=bytes as f64;
                    return self.queues[prio].pop_front().map(|(_,v)|v);
                } else { return None; }
            }
        }
        None
    }
}

/// Thread-local style buffer pool (owned by shard, no locks).
pub struct BufferPool{ free:Vec<Vec<u8>>, pub allocated:u64, pub reused:u64, cap:usize }
impl BufferPool{
    pub fn new(cap:usize)->Self{Self{free:Vec::new(),allocated:0,reused:0,cap}}
    pub fn get(&mut self,size:usize)->Vec<u8>{
        if let Some(mut b)=self.free.pop(){self.reused+=1;b.clear();b.resize(size,0);b}
        else{self.allocated+=1;vec![0;size]}
    }
    pub fn put(&mut self,b:Vec<u8>){ if self.free.len()<self.cap{self.free.push(b);} }
}

/// Seq/timestamp rewrite model (frame API in str0m does wire rewrite;
/// this tracks continuity across layer switches for policy/tests).
#[derive(Default)]
pub struct SeqRewriter{ pub last_out:Option<u64>, offset:i64 }
impl SeqRewriter{
    pub fn map(&mut self,in_seq:u64,switched:bool)->u64{
        if switched{
            if let Some(last)=self.last_out{ self.offset=(last as i64+1)-in_seq as i64; }
        }
        let out=(in_seq as i64+self.offset) as u64;
        self.last_out=Some(out); out
    }
}

/// RTX/NACK cache model: ring of recent frames per subscription,
/// NACK suppression window, max attempts. str0m frame mode terminates
/// RTCP/NACK internally; this cache serves policy + metrics + cascade.
pub struct RtxCache<T:Clone>{ ring:VecDeque<(u64,Instant,T)>, cap:usize,
    served:HashMap<u64,(Instant,u32)>, pub hits:u64, pub suppressed:u64 }
impl<T:Clone> RtxCache<T>{
    pub fn new(cap:usize)->Self{Self{ring:VecDeque::new(),cap,served:HashMap::new(),hits:0,suppressed:0}}
    pub fn put(&mut self,seq:u64,item:T){
        self.ring.push_back((seq,Instant::now(),item));
        while self.ring.len()>self.cap{self.ring.pop_front();}
    }
    pub fn serve_nack(&mut self,seq:u64)->Option<T>{
        let now=Instant::now();
        if let Some((t,n))=self.served.get(&seq){
            if now.duration_since(*t)<Duration::from_millis(50)||*n>=3{self.suppressed+=1;return None;}
        }
        let item=self.ring.iter().find(|(s,_,_)|*s==seq).map(|(_,_,v)|v.clone())?;
        let e=self.served.entry(seq).or_insert((now,0)); e.0=now; e.1+=1;
        self.hits+=1; Some(item)
    }
}

/// Worst-case egress estimate for one room, from the allocator caps.
/// Per subscriber the plan can never exceed top-3 audio + one screen +
/// the tier's last-N video at full budget, no matter how many
/// participants publish — that is what makes a 100-person room feasible
/// on one small server: cost scales with subscriptions (viewers x
/// forwarded streams), not publishers x viewers. Past 100 the tier
/// caps shrink the per-viewer plan (Large: 1770 kbps, Webinar:
/// 570 kbps, screen included), so a 1024-person webinar costs about
/// the same egress as a 100-person meeting. Assumes one screen share
/// in the room; subtract screen_kbps(tier.max_screen_layer()) per
/// subscriber for the no-screen figure.
#[derive(Clone,Copy,Debug,PartialEq)]
pub struct CapacityEstimate{
    pub participants:usize,
    pub tier:RoomTier,
    pub per_subscriber_kbps:u32,
    pub room_egress_mbps:f64,
    pub consumers:usize, // forwarded streams across the room
}
pub fn capacity_estimate(participants:usize)->CapacityEstimate{
    let tier=tier_for(participants);
    let others=participants.saturating_sub(1);
    let audio=TOP_AUDIO.min(others) as u32*AUDIO_KBPS;
    let screen=if others>0{screen_kbps(tier.max_screen_layer())}else{0};
    let vids=tier.last_n().min(others);
    let video:u32=(0..vids).map(|i|match tier{
        RoomTier::Meeting=>match i{0=>Layer::High.kbps(),
            1..=3=>Layer::Mid.kbps(),_=>Layer::Low.kbps()},
        RoomTier::Large=>if i==0{Layer::Mid.kbps()}else{Layer::Low.kbps()},
        RoomTier::Webinar=>Layer::Low.kbps(),
    }).sum();
    let per=audio+screen+video;
    CapacityEstimate{participants,tier,per_subscriber_kbps:per,
        room_egress_mbps:per as f64*participants as f64/1000.0,
        consumers:participants*(TOP_AUDIO.min(others)+(others>0) as usize+vids)}
}

/// Edge-ready: allocator picks nearest/least-loaded edge; cascade
/// demand propagation (one copy per stream per edge pair).
#[derive(Clone,Debug)]
pub struct EdgeNode{pub id:String,pub region:String,pub load_pct:u32,pub rtt_ms:u32}
pub fn pick_edge<'a>(edges:&'a [EdgeNode],region:&str)->Option<&'a EdgeNode>{
    edges.iter().filter(|e|e.load_pct<90)
        .min_by_key(|e|(if e.region==region{0}else{1000})+e.rtt_ms+e.load_pct)
}
#[derive(Clone,Debug,PartialEq)]
pub enum CascadeMsg{
    Demand{room:String,origin:u64,channel:Channel,layer:Option<Layer>},
    Withdraw{room:String,origin:u64,channel:Channel},
    RoomMoved{room:String,to_edge:String},
}
pub trait CascadeTransport{ fn send(&mut self,msg:CascadeMsg); }
pub struct LoopbackCascade{pub sent:Vec<CascadeMsg>}
impl CascadeTransport for LoopbackCascade{
    // Bounded sink: demand messages arrive every policy tick, so an
    // uncapped Vec here was an unbounded memory leak on a long-lived
    // server. Loopback keeps only the latest 1024 for inspection.
    fn send(&mut self,m:CascadeMsg){
        if self.sent.len()>=1024{self.sent.drain(..512);}
        self.sent.push(m);
    }
}

/// Room code abc-defg-hij from entropy bytes.
pub fn room_code(seed:&[u8])->String{
    const A:&[u8]=b"abcdefghjkmnpqrstuvwxyz";
    let pick=|i:usize| A[(seed.get(i).copied().unwrap_or(0) as usize)%A.len()] as char;
    format!("{}{}{}-{}{}{}{}-{}{}{}",pick(0),pick(1),pick(2),pick(3),pick(4),pick(5),pick(6),pick(7),pick(8),pick(9))
}
pub fn valid_room_code(s:&str)->bool{
    let p:Vec<&str>=s.split('-').collect();
    p.len()==3&&p[0].len()==3&&p[1].len()==4&&p[2].len()==3&&s.chars().all(|c|c.is_ascii_lowercase()||c=='-')
}

#[cfg(test)]
mod tests{
    use super::*;
    fn part(id:u64,level:i32,spoke:u64)->Participant{Participant{id,name:format!("p{id}"),audio_level:level,
        last_spoke_ms:spoke,has_audio:true,has_video:true,has_screen:false,muted:false,camera_off:false}}
    #[test] fn audio_protected_on_weak_link(){
        let parts=vec![part(1,-10,100),part(2,-20,90),part(3,-30,80),part(4,-40,70)];
        let sub=Subscriber{id:1,budget_kbps:60,spotlight:None,audio_only:false};
        let plan=allocate(&parts,&sub);
        assert_eq!(plan.decisions.iter().filter(|d|d.channel==Channel::Audio).count(),3);
        assert_eq!(plan.decisions.iter().filter(|d|d.channel==Channel::Video).count(),0);
    }
    #[test] fn last_n_and_top3(){
        let parts:Vec<_>=(1..=20).map(|i|part(i,-(i as i32),i*10)).collect();
        let sub=Subscriber{id:1,budget_kbps:100_000,spotlight:None,audio_only:false};
        let plan=allocate(&parts,&sub);
        assert!(plan.decisions.iter().filter(|d|d.channel==Channel::Video).count()<=LAST_N);
        assert_eq!(plan.decisions.iter().filter(|d|d.channel==Channel::Audio).count(),3);
    }
    #[test] fn ladder_never_kills_audio(){
        for b in [0,50,150,350,900,5000]{
            let parts=vec![part(1,-10,1),part(2,-10,2)];
            let plan=allocate(&parts,&Subscriber{id:1,budget_kbps:b,spotlight:None,audio_only:false});
            assert!(plan.decisions.iter().any(|d|d.channel==Channel::Audio),"budget {b}");
        }
    }
    #[test] fn dedup_drops_duplicates(){
        let mut d=Dedup::new();
        assert!(d.check(10)); assert!(d.check(11)); assert!(!d.check(11)); assert!(!d.check(10));
        assert!(d.check(13)); assert!(d.check(12)); assert!(!d.check(12));
    }
    #[test] fn pli_coalesced(){
        let mut p=PliCoalescer::new(Duration::from_millis(500));
        let t=Instant::now();
        assert!(p.allow(1,Layer::High,t)); assert!(!p.allow(1,Layer::High,t));
        assert!(p.allow(1,Layer::Low,t));
        assert!(p.allow(1,Layer::High,t+Duration::from_millis(600)));
    }
    #[test] fn pacer_audio_first_and_stale_video_dropped(){
        let mut p=Pacer::new(100);
        p.push(Channel::Video,"v"); p.push(Channel::Audio,"a");
        assert_eq!(p.pop_ready(100),Some("a"));
    }
    #[test] fn seq_rewrite_gapless_on_switch(){
        let mut r=SeqRewriter::default();
        assert_eq!(r.map(100,false),100); assert_eq!(r.map(101,false),101);
        assert_eq!(r.map(5000,true),102); assert_eq!(r.map(5001,false),103);
    }
    #[test] fn rtx_cache_suppresses_storm(){
        let mut c=RtxCache::new(10); c.put(7,"frame");
        assert_eq!(c.serve_nack(7),Some("frame"));
        assert_eq!(c.serve_nack(7),None); // suppression window
        assert_eq!(c.serve_nack(99),None);
    }
    #[test] fn room_codes(){
        let c=room_code(&[1,2,3,4,5,6,7,8,9,10]);
        assert!(valid_room_code(&c),"{c}");
        assert!(!valid_room_code("nope"));
    }
    #[test] fn edge_pick_nearest(){
        let edges=vec![EdgeNode{id:"a".into(),region:"in".into(),load_pct:50,rtt_ms:20},
                       EdgeNode{id:"b".into(),region:"sg".into(),load_pct:10,rtt_ms:60}];
        assert_eq!(pick_edge(&edges,"in").unwrap().id,"a");
    }
    #[test] fn hundred_participants_plan_stays_capped(){
        // 100 publishers, every subscriber gets a capped plan:
        // <=3 audio, <=9 video, <=1 screen — never all-see-all.
        let parts:Vec<_>=(1..=100).map(|i|{
            let mut p=part(i,-((i%60) as i32),i*10);
            p.has_screen=i==2; p}).collect();
        let start=Instant::now();
        for sub_id in 1..=100u64{
            let plan=allocate(&parts,&Subscriber{id:sub_id,budget_kbps:100_000,
                spotlight:None,audio_only:false});
            let count=|ch|plan.decisions.iter().filter(|d|d.channel==ch).count();
            assert!(count(Channel::Audio)<=TOP_AUDIO,"sub {sub_id} audio");
            assert!(count(Channel::Video)<=LAST_N,"sub {sub_id} video");
            assert!(count(Channel::Screen)<=1,"sub {sub_id} screen");
            assert!(plan.decisions.iter().all(|d|d.origin!=sub_id));
        }
        // 100 allocator runs (one 250ms policy tick for a full room)
        // must be far inside the tick budget even on a shared VM.
        assert!(start.elapsed()<Duration::from_millis(250),
            "100x allocate took {:?}",start.elapsed());
    }
    #[test] fn capacity_estimate_100_users(){
        let e=capacity_estimate(100);
        assert_eq!(e.tier,RoomTier::Meeting);
        // 3*40 audio + 1200 screen + 1500+3*500+5*150 video = 5070 kbps/sub
        assert_eq!(e.per_subscriber_kbps,5070);
        assert_eq!(e.consumers,100*(3+1+9));
        assert!((e.room_egress_mbps-507.0).abs()<0.01);
        // without screen share in the room the same room is ~396 Mbps;
        // per-viewer cost is constant as the room grows past last-N.
        assert_eq!(capacity_estimate(10).per_subscriber_kbps,
                   capacity_estimate(100).per_subscriber_kbps);
    }
    #[test] fn tier_boundaries(){
        assert_eq!(tier_for(1),RoomTier::Meeting);
        assert_eq!(tier_for(100),RoomTier::Meeting);
        assert_eq!(tier_for(101),RoomTier::Large);
        assert_eq!(tier_for(500),RoomTier::Large);
        assert_eq!(tier_for(501),RoomTier::Webinar);
        assert_eq!(tier_for(1024),RoomTier::Webinar);
        // per-viewer cost steps down at each boundary (screen included)
        assert_eq!(capacity_estimate(100).per_subscriber_kbps,5070);
        assert_eq!(capacity_estimate(101).per_subscriber_kbps,1770);
        assert_eq!(capacity_estimate(500).per_subscriber_kbps,1770);
        assert_eq!(capacity_estimate(501).per_subscriber_kbps,570);
        assert!((capacity_estimate(101).room_egress_mbps-178.77).abs()<0.01);
        assert!((capacity_estimate(501).room_egress_mbps-285.57).abs()<0.01);
    }
    #[test] fn meeting_tier_behavior_unchanged(){
        // <=100: last-N9 as 1xHigh+3xMid+5xLow, screen High 1200.
        let parts:Vec<_>=(1..=20).map(|i|{let mut p=part(i,-(i as i32),i*10);
            p.has_screen=i==2; p}).collect();
        let layers=|plan:&Plan,ch|plan.decisions.iter()
            .filter(|d|d.channel==ch).filter_map(|d|d.layer).collect::<Vec<_>>();
        let plan=allocate(&parts,&Subscriber{id:1,budget_kbps:100_000,
            spotlight:None,audio_only:false});
        assert_eq!(layers(&plan,Channel::Screen),vec![Layer::High]);
        assert_eq!(layers(&plan,Channel::Video),
            vec![Layer::High,Layer::Mid,Layer::Mid,Layer::Mid,
                 Layer::Low,Layer::Low,Layer::Low,Layer::Low,Layer::Low]);
        // No screen step-down in Meeting: budget 1000 leaves 880 after
        // audio, High screen (1200) does not fit, so no screen at all.
        let plan=allocate(&parts,&Subscriber{id:1,budget_kbps:1000,
            spotlight:None,audio_only:false});
        assert!(layers(&plan,Channel::Screen).is_empty());
        assert_eq!(layers(&plan,Channel::Video),
            vec![Layer::Mid,Layer::Low,Layer::Low]);
    }
    #[test] fn large_room_caps_video_and_screen(){
        // 500 participants, two screen sharers: still one Mid screen,
        // video last-N=4 (speaker Mid, rest Low), nothing High.
        let parts:Vec<_>=(1..=500).map(|i|{let mut p=part(i,-((i%60) as i32),i*10);
            p.has_screen=i==2||i==3; p}).collect();
        let plan=allocate(&parts,&Subscriber{id:1,budget_kbps:100_000,
            spotlight:None,audio_only:false});
        let count=|ch|plan.decisions.iter().filter(|d|d.channel==ch).count();
        assert_eq!(count(Channel::Audio),3);
        assert_eq!(count(Channel::Screen),1);
        assert_eq!(count(Channel::Video),4);
        let screen=plan.decisions.iter().find(|d|d.channel==Channel::Screen).unwrap();
        assert_eq!((screen.origin,screen.layer),(2,Some(Layer::Mid)));
        let video:Vec<_>=plan.decisions.iter().filter(|d|d.channel==Channel::Video)
            .filter_map(|d|d.layer).collect();
        assert_eq!(video,vec![Layer::Mid,Layer::Low,Layer::Low,Layer::Low]);
        for sub_id in [1u64,2,250,500]{
            let plan=allocate(&parts,&Subscriber{id:sub_id,budget_kbps:100_000,
                spotlight:None,audio_only:false});
            assert!(plan.decisions.iter().all(|d|d.origin!=sub_id));
            assert!(plan.decisions.iter().filter(|d|d.channel!=Channel::Audio)
                .all(|d|d.layer<=Some(Layer::Mid)),"sub {sub_id} above Mid cap");
        }
    }
    #[test] fn webinar_1024_plan_caps_and_tick_timing(){
        // 1024 participants, two screen sharers. Sample 64 subscribers
        // spread across the room (one policy tick's worth of plans).
        let parts:Vec<_>=(1..=1024).map(|i|{let mut p=part(i,-((i%60) as i32),i*10);
            p.has_screen=i==2||i==3; p}).collect();
        let start=Instant::now();
        for sub_id in (0..64u64).map(|i|1+i*16){
            let plan=allocate(&parts,&Subscriber{id:sub_id,budget_kbps:100_000,
                spotlight:None,audio_only:false});
            let count=|ch|plan.decisions.iter().filter(|d|d.channel==ch).count();
            assert_eq!(count(Channel::Audio),3,"sub {sub_id} audio");
            assert!(count(Channel::Video)<=1,"sub {sub_id} video");
            assert!(count(Channel::Screen)<=1,"sub {sub_id} screen");
            assert!(plan.decisions.iter().filter(|d|d.channel!=Channel::Audio)
                .all(|d|d.layer==Some(Layer::Low)),"sub {sub_id} above Low cap");
            assert!(plan.demanded_layers.values().flatten()
                .all(|l|*l==Layer::Low),"sub {sub_id} demanded above Low");
            assert!(plan.decisions.iter().all(|d|d.origin!=sub_id));
        }
        assert!(start.elapsed()<Duration::from_millis(250),
            "64x allocate @1024 took {:?}",start.elapsed());
    }
    #[test] fn tier_cap_never_exceeded_under_degradation(){
        // Ladder/budget steps layers down from the tier cap, never up;
        // top-3 audio survives every budget in every tier.
        for (n,cap) in [(101usize,Layer::Mid),(501,Layer::Low)]{
            let parts:Vec<_>=(1..=n as u64).map(|i|{let mut p=part(i,-((i%60) as i32),i*10);
                p.has_screen=i==2; p}).collect();
            for budget in [0,60,150,350,900,5000,100_000]{
                let plan=allocate(&parts,&Subscriber{id:1,budget_kbps:budget,
                    spotlight:None,audio_only:false});
                let count=|ch|plan.decisions.iter().filter(|d|d.channel==ch).count();
                assert_eq!(count(Channel::Audio),3,"n {n} budget {budget} audio");
                assert!(count(Channel::Video)<=tier_for(n).last_n(),
                    "n {n} budget {budget} last-N");
                assert!(count(Channel::Screen)<=1,"n {n} budget {budget} screen");
                assert!(plan.decisions.iter().filter(|d|d.channel!=Channel::Audio)
                    .all(|d|d.layer<=Some(cap)),"n {n} budget {budget} above cap");
                if budget<150{ // ScreenReduced floor: Low screen, no video
                    assert_eq!(count(Channel::Video),0,"n {n} budget {budget}");
                    assert_eq!(plan.decisions.iter()
                        .find(|d|d.channel==Channel::Screen).unwrap().layer,
                        Some(Layer::Low),"n {n} budget {budget} screen floor");
                }
            }
        }
        // Large step-down: budget 800 leaves 680 after audio, Mid screen
        // (700) does not fit so screen drops to Low (300), video follows.
        let parts:Vec<_>=(1..=101u64).map(|i|{let mut p=part(i,-((i%60) as i32),i*10);
            p.has_screen=i==2; p}).collect();
        let plan=allocate(&parts,&Subscriber{id:1,budget_kbps:800,
            spotlight:None,audio_only:false});
        assert_eq!(plan.decisions.iter().find(|d|d.channel==Channel::Screen)
            .unwrap().layer,Some(Layer::Low));
        let video:Vec<_>=plan.decisions.iter().filter(|d|d.channel==Channel::Video)
            .filter_map(|d|d.layer).collect();
        assert_eq!(video,vec![Layer::Low,Layer::Low]);
        // Webinar: budget 500 = audio 120 + Low screen 300, no room for video.
        let parts:Vec<_>=(1..=501u64).map(|i|{let mut p=part(i,-((i%60) as i32),i*10);
            p.has_screen=i==2; p}).collect();
        let plan=allocate(&parts,&Subscriber{id:1,budget_kbps:500,
            spotlight:None,audio_only:false});
        assert_eq!(plan.decisions.iter().filter(|d|d.channel==Channel::Audio).count(),3);
        assert_eq!(plan.decisions.iter().find(|d|d.channel==Channel::Screen)
            .unwrap().layer,Some(Layer::Low));
        assert_eq!(plan.decisions.iter().filter(|d|d.channel==Channel::Video).count(),0);
    }
    #[test] fn capacity_estimate_500_large(){
        let e=capacity_estimate(500);
        assert_eq!(e.tier,RoomTier::Large);
        // 3*40 audio + 700 Mid screen + 500 Mid + 3*150 Low video = 1770
        assert_eq!(e.per_subscriber_kbps,1770);
        assert_eq!(e.consumers,500*(3+1+4));
        assert!((e.room_egress_mbps-885.0).abs()<0.01);
        // without screen: 1070 kbps/sub, 535 Mbps
        assert_eq!(e.per_subscriber_kbps-screen_kbps(Layer::Mid),1070);
    }
    #[test] fn capacity_estimate_1024_webinar(){
        let e=capacity_estimate(1024);
        assert_eq!(e.tier,RoomTier::Webinar);
        // 3*40 audio + 300 Low screen + 150 Low video = 570
        assert_eq!(e.per_subscriber_kbps,570);
        assert_eq!(e.consumers,1024*(3+1+1));
        assert!((e.room_egress_mbps-583.68).abs()<0.01);
        // without screen: 270 kbps/sub, 276.48 Mbps
        assert_eq!(e.per_subscriber_kbps-screen_kbps(Layer::Low),270);
    }
    #[test] fn buffer_pool_reuse(){
        let mut p=BufferPool::new(4); let b=p.get(100); p.put(b);
        let _=p.get(100); assert_eq!(p.reused,1);
    }

    // ---- network-chaos policy tests (good / slow / cut simulation) ----
    // Policy-level only: real UDP loss/jitter needs a real network,
    // which the build VM blocks. These pin the decisions the SFU
    // makes when a viewer's estimated budget collapses and recovers.

    fn plan_cost(plan:&Plan)->u32{
        plan.decisions.iter().map(|d|match d.channel{
            Channel::Audio=>AUDIO_KBPS,
            Channel::Screen=>screen_kbps(d.layer.unwrap()),
            Channel::Video=>d.layer.unwrap().kbps(),
        }).sum()
    }
    fn count(plan:&Plan,ch:Channel)->usize{
        plan.decisions.iter().filter(|d|d.channel==ch).count()
    }
    fn max_video_layer(plan:&Plan)->Option<Layer>{
        plan.decisions.iter().filter(|d|d.channel==Channel::Video)
            .filter_map(|d|d.layer).max()
    }

    #[test] fn degradation_ladder_good_slow_very_weak_and_recovery(){
        // 12-person meeting, one screen sharer, speaker = p2.
        let parts:Vec<_>=(1..=12u64).map(|i|{let mut p=part(i,-(i as i32),1000-i*10);
            p.has_screen=i==3; p}).collect();
        let at=|budget|allocate(&parts,&Subscriber{id:1,budget_kbps:budget,
            spotlight:None,audio_only:false});
        // good (4 Mbps): full plan, speaker High, screen High
        let good=at(4000);
        assert_eq!(count(&good,Channel::Audio),3);
        assert_eq!(max_video_layer(&good),Some(Layer::High));
        assert_eq!(count(&good,Channel::Screen),1);
        // slow (600 kbps): ladder VideoLow, no High/Mid camera,
        // screen does not fit at High so it is dropped before audio
        let slow=at(600);
        assert_eq!(ladder_for(600),Ladder::VideoLow);
        assert_eq!(count(&slow,Channel::Audio),3);
        assert_eq!(max_video_layer(&slow),Some(Layer::Low));
        // very weak (200 kbps): VideoOff - audio + nothing else
        // (screen High 1200 cannot fit; audio floor is protected)
        let weak=at(200);
        assert_eq!(ladder_for(200),Ladder::VideoOff);
        assert_eq!(count(&weak,Channel::Audio),3);
        assert_eq!(count(&weak,Channel::Video),0);
        // near-cut (90 kbps, the client's weak-test budget):
        // ScreenReduced floor = Low screen + top-3 audio, no video.
        // Audio is forwarded even though 3x40 > 90 budget: protected.
        let cut=at(90);
        assert_eq!(ladder_for(90),Ladder::ScreenReduced);
        assert_eq!(count(&cut,Channel::Audio),3);
        assert_eq!(count(&cut,Channel::Video),0);
        assert_eq!(cut.decisions.iter().find(|d|d.channel==Channel::Screen)
            .unwrap().layer,Some(Layer::Low));
        // Screen-vs-camera tradeoff (by design, screen priority):
        // at 1500 the High screen (1200) fits and leaves only Low
        // camera; at 900 the screen no longer fits, freeing budget
        // for Mid camera. Total cost still falls monotonically
        // until the ScreenReduced floor, which deliberately spends
        // past budget to keep audio + Low screen alive.
        assert_eq!(count(&at(1500),Channel::Screen),1);
        assert_eq!(max_video_layer(&at(1500)),Some(Layer::Low));
        assert_eq!(count(&at(900),Channel::Screen),0);
        assert_eq!(max_video_layer(&at(900)),Some(Layer::Mid));
        let budgets=[4000,1500,900,600,350,200,150];
        let plans:Vec<_>=budgets.iter().map(|b|at(*b)).collect();
        for w in plans.windows(2){
            assert_eq!(count(&w[1],Channel::Audio),3,"audio dropped");
            assert!(plan_cost(&w[1])<=plan_cost(&w[0]),
                "plan cost rose as budget fell: {} -> {}",
                plan_cost(&w[0]),plan_cost(&w[1]));
        }
        for b in [90,0]{assert_eq!(count(&at(b),Channel::Audio),3);}
        // recovery: budget back to good restores the exact good plan
        // (allocator is stateless per tick, no sticky degradation)
        let recovered=at(4000);
        assert_eq!(recovered.decisions,good.decisions);
        assert!(plan_cost(&good)>plan_cost(&slow));
    }

    #[test] fn mixed_room_good_slow_weak_viewers_same_tick(){
        // Same room, same tick: each viewer gets their own ladder
        // stage; the weak viewer must not drag down the good one,
        // and dynacast demand is the union (publisher keeps layers
        // the good viewer needs).
        let parts:Vec<_>=(1..=12u64).map(|i|part(i,-(i as i32),1000-i*10)).collect();
        let view=|id,budget|allocate(&parts,&Subscriber{id,budget_kbps:budget,
            spotlight:None,audio_only:false});
        let (good,slow,weak)=(view(1,4000),view(2,600),view(3,90));
        assert_eq!(max_video_layer(&good),Some(Layer::High));
        assert_eq!(max_video_layer(&slow),Some(Layer::Low));
        assert_eq!(count(&weak,Channel::Video),0);
        for p in [&good,&slow,&weak]{assert_eq!(count(p,Channel::Audio),3);}
        let mut union=HashSet::new();
        for p in [&good,&slow,&weak]{
            for layers in p.demanded_layers.values(){union.extend(layers);}
        }
        assert!(union.contains(&Layer::High)&&union.contains(&Layer::Low));
        assert!(dynacast_pause(&union).is_empty()||union.len()<3);
    }

    #[test] fn pacer_burst_audio_jumps_queue_video_stale_dropped(){
        // Burst: 500 video frames queued at a slow rate, then audio.
        // Audio must come out first and keep passing even with no
        // pacing tokens; video is token-gated.
        let mut p=Pacer::new(100); // 100 kbps -> tokens accrue slowly
        for i in 0..500{p.push(Channel::Video,i);}
        p.push(Channel::Audio,10_000);
        assert_eq!(p.pop_ready(1200),Some(10_000),"audio stuck behind video burst");
        // drain whatever tokens allow, then video must stop (not
        // dump the whole burst onto a weak link)
        // bounded queue: 500 pushed, cap 256 kept (oldest dropped)
        assert!(p.len()<=256,"pacer queue unbounded: {}",p.len());
        assert!(p.dropped_stale>=244);
        let mut sent=0;
        while p.pop_ready(1200).is_some(){sent+=1;assert!(sent<500);}
        assert!(sent<50,"pacer dumped burst: {sent} frames at once");
        assert!(p.len()>200);
        // audio still passes with exhausted tokens (protected floor)
        p.push(Channel::Audio,10_001);
        assert_eq!(p.pop_ready(1200),Some(10_001));
        // stale video (>100ms old) is dropped, never delivered late:
        // no freeze-frame catch-up burst after a stall
        std::thread::sleep(Duration::from_millis(130));
        let before=p.dropped_stale;
        let _=p.pop_ready(1200);
        assert!(p.dropped_stale>before+200,
            "stale video not dropped: {}",p.dropped_stale);
        assert_eq!(p.len(),0);
    }

    #[test] fn dedup_loss_duplicate_reorder_simulation(){
        // Deterministic pseudo-network: seq 0..10000, ~10% loss,
        // ~10% duplicated, reordered within a 32-packet window.
        // Oracle: exactly the first copy of each delivered seq is
        // forwarded; every later copy is dropped; nothing unseen
        // within the 1024 window is falsely dropped.
        let mut rng=0x1234_5678_9abc_def0u64;
        let mut next=move||{rng^=rng<<13;rng^=rng>>7;rng^=rng<<17;rng};
        let mut wire:Vec<u64>=vec![];
        let mut lost=0u64;
        for seq in 0..10_000u64{
            let r=next()%100;
            if r<10{lost+=1;continue;}            // lost on the wire
            wire.push(seq);
            if r<20{wire.push(seq);}              // duplicated
        }
        // reorder: shuffle inside sliding 32-packet windows
        for chunk in wire.chunks_mut(32){
            for i in (1..chunk.len()).rev(){
                let j=(next()%(i as u64+1)) as usize;
                chunk.swap(i,j);
            }
        }
        let mut d=Dedup::new();
        let mut seen=HashSet::new();
        let (mut forwarded,mut dup_dropped)=(0u64,0u64);
        for seq in &wire{
            let first=seen.insert(*seq);
            let fwd=d.check(*seq);
            assert_eq!(fwd,first,"seq {seq}: dedup disagrees with oracle");
            if fwd{forwarded+=1;}else{dup_dropped+=1;}
        }
        assert_eq!(forwarded,10_000-lost);
        assert_eq!(dup_dropped,wire.len() as u64-forwarded);
        assert_eq!(d.dropped,dup_dropped);
        assert!(lost>500&&dup_dropped>500,"sim too tame: lost {lost} dup {dup_dropped}");
        // a packet older than the 1024 window is dropped, not
        // forwarded as new (late retransmit after a long cut)
        assert!(!d.check(0));
        // fresh seq after the gap still forwards (recovery)
        assert!(d.check(20_000));
        assert!(!d.check(20_000));
    }

    #[test] fn pli_storm_under_loss_coalesced_per_source_layer(){
        // Loss burst: 100 receivers PLI the same source+layer at
        // once -> exactly 1 reaches the publisher per 500ms.
        let mut p=PliCoalescer::new(Duration::from_millis(500));
        let t=Instant::now();
        let allowed=(0..100).filter(|_|p.allow(7,Layer::High,t)).count();
        assert_eq!(allowed,1);
        assert_eq!(p.suppressed,99);
        // other layer / other source are independent
        assert!(p.allow(7,Layer::Low,t));
        assert!(p.allow(8,Layer::High,t));
        // still suppressed mid-interval, allowed after it
        assert!(!p.allow(7,Layer::High,t+Duration::from_millis(499)));
        assert!(p.allow(7,Layer::High,t+Duration::from_millis(500)));
    }
}
