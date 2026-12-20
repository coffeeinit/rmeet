//! Headless SFU media test: 2 str0m peers join one room, peer A sends
//! Opus frames, peer B must receive forwarded audio via the SFU.
//! Usage: cargo run --release --bin sfu_test_client -- http://127.0.0.1:3100
use std::io::{Read,Write};
use std::net::{TcpStream,UdpSocket};
use std::time::{Duration,Instant};
use str0m::change::{SdpAnswer,SdpOffer};
use str0m::media::{Direction,Frequency,MediaKind,MediaTime,Mid};
use str0m::net::{Protocol,Receive};
use str0m::{Candidate,Event,Input,Output,Rtc};

fn http_post(base:&str,path:&str,body:&str)->String{
    let host=base.trim_start_matches("http://");
    let mut s=TcpStream::connect(host).unwrap();
    write!(s,"POST {path} HTTP/1.1\r\nhost: {host}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",body.len()).unwrap();
    let mut resp=String::new(); s.read_to_string(&mut resp).unwrap();
    resp.split("\r\n\r\n").nth(1).unwrap_or("").to_string()
}
struct Peer{rtc:Rtc,sock:UdpSocket,mid:Mid,received:usize,cid:Option<str0m::channel::ChannelId>}
fn make_peer(base:&str,room:&str,token:&str,name:&str)->Peer{
    let sock=UdpSocket::bind("127.0.0.1:0").unwrap();
    sock.set_read_timeout(Some(Duration::from_millis(5))).unwrap();
    let mut rtc=Rtc::builder().build(Instant::now());
    rtc.add_local_candidate(Candidate::host(sock.local_addr().unwrap(),"udp").unwrap());
    let mut change=rtc.sdp_api();
    let cid=change.add_channel("control".into());
    let mid=change.add_media(MediaKind::Audio,Direction::SendOnly,None,None,None);
    let (offer,pending)=change.apply().unwrap();
    let body=serde_json::json!({"room":room,"name":name,"join_token":token,"offer":offer}).to_string();
    let resp=http_post(base,"/join",&body);
    let v:serde_json::Value=serde_json::from_str(&resp).unwrap_or_else(|_|panic!("join resp: {resp}"));
    let answer:SdpAnswer=serde_json::from_value(v["answer"].clone()).unwrap();
    rtc.sdp_api().accept_answer(pending,answer).unwrap();
    Peer{rtc,sock,mid,received:0,cid:Some(cid)}
}
fn pump(p:&mut Peer){
    loop{
        match p.rtc.poll_output(){
            Ok(Output::Transmit(t))=>{let _=p.sock.send_to(&t.contents,t.destination);}
            Ok(Output::Timeout(_))=>break,
            Ok(Output::Event(e))=>match e{
                Event::MediaData(d)=>{p.received+=1;let _=d;}
                Event::ChannelData(d)=>{
                    if let Ok(offer)=serde_json::from_slice::<SdpOffer>(&d.data){
                        if let Ok(ans)=p.rtc.sdp_api().accept_offer(offer){
                            if let Some(mut ch)=p.cid.and_then(|id|p.rtc.channel(id)){
                                let _=ch.write(false,serde_json::to_string(&ans).unwrap().as_bytes());
                            }
                        }
                    }
                }
                Event::ChannelOpen(cid,_)=>p.cid=Some(cid),
                _=>{}
            }
            Err(_)=>break,
        }
    }
    let mut buf=[0u8;2048];
    if let Ok((n,src))=p.sock.recv_from(&mut buf){
        if let Ok(contents)=buf[..n].try_into(){
            let input=Input::Receive(Instant::now(),Receive{proto:Protocol::Udp,source:src,
                destination:p.sock.local_addr().unwrap(),contents});
            let _=p.rtc.handle_input(input);
        }
    }
    let _=p.rtc.handle_input(Input::Timeout(Instant::now()));
}
fn main(){
    str0m::crypto::from_feature_flags().install_process_default();
    let base=std::env::args().nth(1).unwrap_or("http://127.0.0.1:3100".into());
    let room_resp=http_post(&base,"/rooms","{}");
    let room:serde_json::Value=serde_json::from_str(&room_resp).unwrap();
    let code=room["code"].as_str().unwrap(); let token=room["host_token"].as_str().unwrap();
    println!("room {code}");
    let mut a=make_peer(&base,code,token,"A");
    let mut b=make_peer(&base,code,token,"B");
    let start=Instant::now(); let mut sent=0u64;
    while start.elapsed()<Duration::from_secs(15){
        pump(&mut a); pump(&mut b);
        if start.elapsed()>Duration::from_secs(2) && sent<100{
            if let Some(writer)=a.rtc.writer(a.mid){
                let pt=writer.payload_params().find(|p|format!("{:?}",p.spec().codec).contains("Opus"))
                    .map(|p|p.pt());
                if let Some(pt)=pt{
                    // minimal Opus frame (silence-ish TOC + payload)
                    let frame=vec![0x78u8;40];
                    let time=MediaTime::new(sent*960,Frequency::FORTY_EIGHT_KHZ);
                    if writer.write(pt,Instant::now(),time,frame).is_ok(){sent+=1;}
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if b.received>=10{break;}
    }
    println!("sent={sent} b_received={}",b.received);
    if b.received>=10{println!("SFU MEDIA TEST PASS");}
    else{println!("SFU MEDIA TEST FAIL");std::process::exit(1);}
}
