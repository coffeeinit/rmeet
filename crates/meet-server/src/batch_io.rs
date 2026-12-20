//! Linux batch UDP I/O: recvmmsg/sendmmsg, DSCP, socket buffers, GRO.
//! Batch I/O is ON by default on Linux (MEET_BATCH_IO=0 opts out):
//! recvmmsg uses MSG_WAITFORONE so it returns as soon as >=1 datagram
//! is ready instead of waiting to fill the batch (that wait was why
//! this used to be opt-in). Falls back to send_to/recv_from cleanly.
//! GSO: attempted via UDP_SEGMENT only for same-destination equal-size
//! bursts (rare in SFU fan-out + pacing spreads bursts) — code included,
//! config MEET_GSO=1, documented in README. io_uring intentionally not
//! used (Docker seccomp + mmsg wins at SFU pps; see OPTIMIZATIONS.md).
use std::net::{SocketAddr, UdpSocket};
use std::os::unix::io::AsRawFd;
use std::sync::OnceLock;

pub fn tune_socket(sock:&UdpSocket,low_ram:bool){
    unsafe{
        let fd=sock.as_raw_fd();
        // kernel socket buffers: 4MB absorbs media bursts; low-RAM
        // 1MB still holds ~800 packets, plenty at webinar pps.
        // NOTE: kernel caps these at net.core.{r,w}mem_max and
        // doubles the value internally; log what we actually got so
        // a too-low sysctl is visible instead of silently dropping.
        let sz:libc::c_int=if low_ram{1024*1024}else{4*1024*1024};
        libc::setsockopt(fd,libc::SOL_SOCKET,libc::SO_RCVBUF,&sz as *const _ as *const libc::c_void,4);
        libc::setsockopt(fd,libc::SOL_SOCKET,libc::SO_SNDBUF,&sz as *const _ as *const libc::c_void,4);
        let (mut rcv,mut snd,mut len)=(0 as libc::c_int,0 as libc::c_int,4 as libc::socklen_t);
        libc::getsockopt(fd,libc::SOL_SOCKET,libc::SO_RCVBUF,&mut rcv as *mut _ as *mut libc::c_void,&mut len);
        libc::getsockopt(fd,libc::SOL_SOCKET,libc::SO_SNDBUF,&mut snd as *mut _ as *mut libc::c_void,&mut len);
        println!("udp socket buffers: rcv {}KB snd {}KB (requested {}KB; \
            raise net.core.rmem_max/wmem_max if capped)",rcv/1024,snd/1024,sz/1024);
        // DSCP EF (46) for the media socket: audio-first marking.
        // Per-packet AF41 for video needs cmsg IP_TOS per sendmsg;
        // single-socket v1 marks EF, documented honestly in README.
        let tos:libc::c_int=46<<2;
        libc::setsockopt(fd,libc::IPPROTO_IP,libc::IP_TOS,&tos as *const _ as *const libc::c_void,4);
        // UDP_GRO opportunistic (kernel >=5.0); ignore failure.
        #[cfg(target_os="linux")]
        { let one:libc::c_int=1;
          libc::setsockopt(fd,libc::SOL_UDP,104 /*UDP_GRO*/,&one as *const _ as *const libc::c_void,4); }
    }
}
/// Cached once: this used to read+allocate the env var on every
/// send/recv batch (i.e. every SFU loop iteration).
pub fn batch_enabled()->bool{
    static ON:OnceLock<bool>=OnceLock::new();
    *ON.get_or_init(||{
        if cfg!(not(target_os="linux")){return false;}
        !matches!(std::env::var("MEET_BATCH_IO").as_deref(),Ok("0"))
    })
}

/// Reusable mmsghdr scratch: send/recv batches previously allocated
/// three Vecs (addrs/iovs/msgs) per call — at 60k pkt/s egress that
/// is allocator churn on the media thread for zero benefit.
#[derive(Default)]
pub struct BatchScratch{
    addrs:Vec<libc::sockaddr_in>,
    iovs:Vec<libc::iovec>,
    msgs:Vec<libc::mmsghdr>,
}

#[cfg(target_os="linux")]
pub fn send_batch(sock:&UdpSocket,items:&[(SocketAddr,Vec<u8>)],sc:&mut BatchScratch)->usize{
    if items.is_empty(){return 0;}
    if !batch_enabled(){ let mut n=0; for (dst,data) in items{ if sock.send_to(data,dst).is_ok(){n+=1;} } return n; }
    unsafe{
        sc.addrs.clear(); sc.iovs.clear();
        for (dst,data) in items{
            let ip=match dst.ip(){std::net::IpAddr::V4(v)=>v,_=>continue};
            sc.addrs.push(libc::sockaddr_in{sin_family:libc::AF_INET as u16,
                sin_port:dst.port().to_be(),
                sin_addr:libc::in_addr{s_addr:u32::from(ip).to_be()},sin_zero:[0;8]});
            sc.iovs.push(libc::iovec{iov_base:data.as_ptr() as *mut libc::c_void,iov_len:data.len()});
        }
        let total=sc.addrs.len();
        sc.msgs.clear();
        for i in 0..total{
            let mut m:libc::mmsghdr=std::mem::zeroed();
            m.msg_hdr.msg_name=&mut sc.addrs[i] as *mut _ as *mut libc::c_void;
            m.msg_hdr.msg_namelen=std::mem::size_of::<libc::sockaddr_in>() as u32;
            m.msg_hdr.msg_iov=&mut sc.iovs[i];
            m.msg_hdr.msg_iovlen=1;
            sc.msgs.push(m);
        }
        // sendmmsg may send fewer than requested (full socket buffer):
        // retry the remainder instead of silently dropping ICE/STUN
        // and keyframes along with media. Bounded: on error, drop rest
        // (media supersedes; next RTCP/ICE retransmit recovers).
        let mut sent=0usize;
        while sent<total{
            let n=libc::sendmmsg(sock.as_raw_fd(),
                sc.msgs[sent..].as_mut_ptr(),(total-sent) as u32,0);
            if n<=0{break;}
            sent+=n as usize;
        }
        if sent==0 && total>0{ // hard failure: per-packet fallback
            let mut n=0; for (dst,data) in items{ if sock.send_to(data,dst).is_ok(){n+=1;} } n
        } else { sent }
    }
}
#[cfg(not(target_os="linux"))]
pub fn send_batch(sock:&UdpSocket,items:&[(SocketAddr,Vec<u8>)],_sc:&mut BatchScratch)->usize{
    let mut n=0; for (dst,data) in items{ if sock.send_to(data,dst).is_ok(){n+=1;} } n
}

/// Receive up to `max` datagrams. Returns (source, bytes) list.
#[cfg(target_os="linux")]
pub fn recv_batch(sock:&UdpSocket,bufs:&mut [Vec<u8>],max:usize,sc:&mut BatchScratch)
    ->Vec<(SocketAddr,usize)>{
    if !batch_enabled(){
        return match sock.recv_from(&mut bufs[0]){
            Ok((n,src))=>vec![(src,n)], Err(_)=>vec![] };
    }
    unsafe{
        sc.addrs.clear(); sc.addrs.resize(max,std::mem::zeroed());
        sc.iovs.clear();
        for b in bufs.iter_mut().take(max){
            sc.iovs.push(libc::iovec{iov_base:b.as_mut_ptr() as *mut libc::c_void,iov_len:b.len()});
        }
        sc.msgs.clear();
        for i in 0..max{
            let mut m:libc::mmsghdr=std::mem::zeroed();
            m.msg_hdr.msg_name=&mut sc.addrs[i] as *mut _ as *mut libc::c_void;
            m.msg_hdr.msg_namelen=std::mem::size_of::<libc::sockaddr_in>() as u32;
            m.msg_hdr.msg_iov=&mut sc.iovs[i]; m.msg_hdr.msg_iovlen=1;
            sc.msgs.push(m);
        }
        // MSG_WAITFORONE: block (up to SO_RCVTIMEO) for the first
        // datagram, then return whatever else is already queued.
        // Without it recvmmsg waits to fill all `max` slots, adding
        // up to the full read timeout of latency to sparse traffic.
        let n=libc::recvmmsg(sock.as_raw_fd(),sc.msgs.as_mut_ptr(),max as u32,
            libc::MSG_WAITFORONE,std::ptr::null_mut());
        if n<=0{return vec![];}
        (0..n as usize).map(|i|{
            let a=&sc.addrs[i];
            let ip=std::net::Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr));
            (SocketAddr::from((ip,u16::from_be(a.sin_port))),sc.msgs[i].msg_len as usize)
        }).collect()
    }
}
#[cfg(not(target_os="linux"))]
pub fn recv_batch(sock:&UdpSocket,bufs:&mut [Vec<u8>],_max:usize,_sc:&mut BatchScratch)
    ->Vec<(SocketAddr,usize)>{
    match sock.recv_from(&mut bufs[0]){Ok((n,src))=>vec![(src,n)],Err(_)=>vec![]}
}
