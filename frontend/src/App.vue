<script setup>
import {ref,reactive,computed,onMounted,nextTick} from 'vue'
const view=ref('home'),room=ref(''),codeIn=ref(''),name=ref(''),msg=ref('')
const isHost=ref(false),muted=ref(false),camOff=ref(false),weak=ref(false)
const knockQueue=reactive([]),side=ref(''),chat=reactive([]),chatIn=ref(''),people=ref([])
const peopleSearch=ref(''),presenceCount=ref(null),waitingGuests=ref(null) // null = server didn't send it
const roomsMeta=ref({count:null,max:null})
const stats=ref(''),tiles=reactive([]),speaking=ref(''),rooms=ref([]),roomsErr=ref(''),clock=ref(''),mediaErr=ref(''),iceMsg=ref('')
const handUp=ref(false),locked=ref(false),reactOpen=ref(false),floating=reactive([])
const caption=ref(null),ccOn=ref(false),recording=ref(false),settingsOpen=ref(false),toastMsg=ref('')
const cams=ref([]),mics=ref([]),speakers=ref([]),selCam=ref(''),selMic=ref(''),selSpeaker=ref('')
const roomsLoading=ref(true),busy=ref(''),unread=ref(0),connState=ref('')
const hostTokens=JSON.parse(localStorage.hostTokens||sessionStorage.hostTokens||'{}')
const saveHostToken=(code,tok)=>{hostTokens[code]=tok;localStorage.hostTokens=JSON.stringify(hostTokens)}
name.value=localStorage.meetName||''
const MAX_PARTICIPANTS=1024,MAX_ROOMS=10,PEOPLE_RENDER_CAP=100
const fmtNum=n=>(n??0).toLocaleString()
// Server may send presence.count (total, list may be partial) and
// presence.guests (waiting count, or a list); fall back to what we have.
const participantCount=computed(()=>presenceCount.value??people.value.length)
const waitingCount=computed(()=>Math.max(waitingGuests.value??0,knockQueue.length))
const hasWaitingInfo=computed(()=>waitingGuests.value!==null||knockQueue.length>0)
// Host first, then hand-raised, then A-Z; search is case-insensitive on name.
const filteredPeople=computed(()=>{const q=peopleSearch.value.trim().toLowerCase()
  const rank=p=>p.host?0:p.hand?1:2
  return people.value.filter(p=>!q||(p.name||'').toLowerCase().includes(q))
    .slice().sort((a,b)=>rank(a)-rank(b)||(a.name||'').localeCompare(b.name||''))})
const visiblePeople=computed(()=>filteredPeople.value.slice(0,PEOPLE_RENDER_CAP))
const hiddenPeople=computed(()=>Math.max(0,filteredPeople.value.length-visiblePeople.value.length))
const roomsCount=computed(()=>roomsMeta.value.count??rooms.value.length)
const roomsMax=computed(()=>roomsMeta.value.max??MAX_ROOMS)
const roomParticipants=r=>Array.isArray(r.participants)?r.participants.length:(r.participants??r.count??0)
const roomCapacity=r=>r.max_participants??r.capacity??r.max??MAX_PARTICIPANTS
const roomWaiting=r=>{const g=r.guests??r.guest_count??r.waiting_guests??r.waiting
  return Array.isArray(g)?g.length:(typeof g==='number'?g:null)}
const pipOk=!!(document.pictureInPictureEnabled||window.documentPictureInPicture)
const tick=()=>clock.value=new Date().toLocaleTimeString([],{hour:'numeric',minute:'2-digit'})
tick();setInterval(tick,30000)
let hostToken='',joinToken='',localStream,screenStream,pc,dc,ws,videoSender,audioSender,negotiateFn
let wsIntentional=false,reconnectTimer=null,reconnectDelay=1000,inCall=false,statsTimer=null,iceRestartTried=false
const resumeKey=()=>'resume:'+room.value
let recog=null,lastInterim=0,recorder=null,recorderCtx=null,recChunks=[],remoteAudios=[],captionTimer,toastTimer,floatId=0
const myName=()=>name.value||'Guest'
const wsSend=o=>{if(ws?.readyState===1)ws.send(JSON.stringify(o))}
function toast(t){toastMsg.value=t;clearTimeout(toastTimer);toastTimer=setTimeout(()=>toastMsg.value='',3000)}
onMounted(async()=>{addEventListener('keydown',onKey)
  const m=location.pathname.match(/\/room\/([a-z0-9-]+)/i)
  if(m){room.value=m[1].toLowerCase();await enterRoom(room.value)}
  else loadRooms()})
async function loadRooms(){roomsLoading.value=true
  try{const r=await fetch('/rooms');if(!r.ok)throw new Error(r.status)
    const j=await r.json()
    if(Array.isArray(j)){rooms.value=j;roomsMeta.value={count:null,max:null}}
    else{rooms.value=j.rooms||[] // tolerate {rooms,count,max_rooms} if server adds it
      roomsMeta.value={count:j.count??j.total??null,max:j.max_rooms??j.max??j.capacity??null}}
    roomsErr.value=''}
  catch(e){roomsErr.value='Could not load rooms — is the server running?'}
  finally{roomsLoading.value=false}}
const fmtTime=s=>new Date(s*1000).toLocaleString([],{dateStyle:'medium',timeStyle:'short'})
async function enterRoom(code){ // only rooms actually created can be joined
  const r=await fetch('/rooms/'+encodeURIComponent(code))
  if(!r.ok){const j=await r.json().catch(()=>({}))
    view.value='home';msg.value=j.message||'This room does not exist.'
    history.replaceState(null,'','/');loadRooms();return}
  isHost.value=false;hostToken=''
  if(hostTokens[code]){hostToken=hostTokens[code];isHost.value=true}
  showLobby()}
async function deleteRoom(code){
  if(!confirm('Delete room '+code+'? Everyone in it will be disconnected.'))return
  busy.value='del:'+code
  try{const r=await fetch('/rooms/'+encodeURIComponent(code),{method:'DELETE',
      headers:{'x-host-token':hostTokens[code]||''}})
    if(!r.ok){const j=await r.json().catch(()=>({}))
      roomsErr.value=j.message||'Delete failed.'}
    else toast('Room '+code+' deleted')}
  catch(e){roomsErr.value='Delete failed — server unreachable.'}
  finally{busy.value='';loadRooms()}}
async function newMeeting(){if(busy.value)return;busy.value='new';msg.value=''
  try{const r=await fetch('/rooms',{method:'POST'});const j=await r.json()
    if(!r.ok)throw new Error(j.message||('Server error '+r.status))
    room.value=j.code;hostToken=j.host_token;saveHostToken(j.code,hostToken);isHost.value=true
    history.replaceState(null,'','/room/'+room.value);showLobby()}
  catch(e){msg.value='Could not create a meeting: '+(e.message||e)}
  finally{busy.value=''}}
async function joinByCode(){const m=codeIn.value.toLowerCase().match(/([a-z]{3}-[a-z]{4}-[a-z]{3})/)
  if(!m){msg.value='Enter a valid code like abc-defg-hij';return}
  room.value=m[1];isHost.value=false
  history.replaceState(null,'','/room/'+room.value);await enterRoom(room.value)}
function mediaErrorText(e){
  if(!window.isSecureContext||!navigator.mediaDevices?.getUserMedia)
    return 'Camera/mic needs HTTPS (or localhost). Open the https:// tunnel link, not the http:// LAN address.'
  if(e?.name==='NotAllowedError'||e?.name==='SecurityError')
    return 'Camera/mic permission was denied. Tap the site-settings/lock icon, allow Camera and Microphone, then Retry. (In-app browsers often block this — open in Safari/Chrome.)'
  if(e?.name==='NotFoundError'||e?.name==='OverconstrainedError')
    return 'No camera/mic matches those settings on this device. Retry uses simpler settings.'
  if(e?.name==='NotReadableError')
    return 'Camera/mic is busy in another app. Close it, then Retry.'
  return 'Camera/mic unavailable: '+(e?.message||e)}
async function acquireMedia(){
  mediaErr.value=''
  if(!window.isSecureContext||!navigator.mediaDevices?.getUserMedia){
    localStream=new MediaStream();muted.value=true;camOff.value=true
    mediaErr.value=mediaErrorText(null);return}
  // ideal (not exact) constraints, then progressively simpler fallbacks:
  // exact 720p30 throws OverconstrainedError on many phone cameras.
  const tries=[
    {audio:{echoCancellation:true,noiseSuppression:true},
     video:{width:{ideal:1280},height:{ideal:720},frameRate:{ideal:30}}},
    {audio:true,video:true},
    {audio:true},
    {video:true}]
  let lastErr=null
  for(const c of tries){
    try{localStream=await navigator.mediaDevices.getUserMedia(c);lastErr=null;break}
    catch(e){lastErr=e
      // permission denied will not change by retrying weaker constraints
      if(e.name==='NotAllowedError'||e.name==='SecurityError')break}}
  if(lastErr||!localStream){localStream=new MediaStream();mediaErr.value=mediaErrorText(lastErr)}
  muted.value=!localStream.getAudioTracks().length
  camOff.value=!localStream.getVideoTracks().length
  if(mediaErr.value&&localStream.getTracks().length)
    mediaErr.value+=' Joined with what is available — you can still join.'
  const p=document.getElementById('preview');if(p)p.srcObject=localStream}
async function retryMedia(){localStream?.getTracks().forEach(t=>t.stop());await acquireMedia()}
async function showLobby(){view.value='lobby';await nextTick();await acquireMedia()}
async function copyLink(){try{await navigator.clipboard.writeText(location.origin+'/room/'+room.value)
  toast('Link copied')}catch(_){toast('Copy failed — link: '+location.origin+'/room/'+room.value)}}
function toggleMic(){muted.value=!muted.value;localStream?.getAudioTracks().forEach(t=>t.enabled=!muted.value);sendState()}
function toggleCam(){camOff.value=!camOff.value;localStream?.getVideoTracks().forEach(t=>t.enabled=!camOff.value);sendState()}
function askToJoin(){localStorage.meetName=name.value;connState.value='connecting'
  msg.value=isHost.value?'Joining…':'Asking to join… waiting for host'
  wsIntentional=false;reconnectDelay=1000;connectWs()}
// Signaling reconnect with exponential backoff (1s -> 15s cap +
// jitter): an internet cut must not need a manual reload. Guests
// re-hello with their resume token (host already admitted them, no
// second knock); the host re-hellos with the host token. Terminal
// states (rejected/removed/room_closed/locked/error/leave) set
// wsIntentional so we never reconnect-loop against the host's call.
function connectWs(){
  ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/signal')
  ws.onclose=()=>{if(wsIntentional)return
    if(view.value!=='call'&&view.value!=='lobby')return
    connState.value='reconnecting'
    if(view.value==='lobby')msg.value='Connection lost — reconnecting…'
    const delay=reconnectDelay+Math.random()*500
    reconnectDelay=Math.min(reconnectDelay*2,15000)
    clearTimeout(reconnectTimer);reconnectTimer=setTimeout(connectWs,delay)}
  ws.onerror=()=>{try{ws.close()}catch(_){}} // onclose schedules retry
  ws.onopen=()=>ws.send(JSON.stringify({type:'hello',room:room.value,name:name.value||'Guest',
    role:isHost.value?'host':'guest',
    token:isHost.value?hostToken:(sessionStorage[resumeKey()]||'')}))
  ws.onmessage=e=>{const m=JSON.parse(e.data)
    if(m.type==='accepted'){joinToken=m.join_token;connState.value='connected'
      reconnectDelay=1000
      if(m.resume_token)sessionStorage[resumeKey()]=m.resume_token
      if(inCall){sendState();toast(m.resumed?'Reconnected':'Signaling reconnected')}
      else startCall()}
    else if(m.type==='rejected'){wsIntentional=true;msg.value='The host rejected your request.'}
    else if(m.type==='waiting_host')msg.value='Waiting for the host to start…'
    else if(m.type==='knock')enqueueKnock(m)
    else if(m.type==='knock_batch')(m.guests||[]).forEach(enqueueKnock)
    else if(m.type==='chat')pushChat([m])
    else if(m.type==='chat_batch')pushChat(m.messages||[])
    else if(m.type==='presence'){people.value=(m.participants||[]).map(p=>typeof p==='string'?{name:p}:p)
      presenceCount.value=typeof m.count==='number'?m.count:null
      const g=m.guests??m.guest_count??m.waiting_guests??m.waiting
      waitingGuests.value=Array.isArray(g)?g.length:(typeof g==='number'?g:null)
      if(typeof m.recording==='boolean')recording.value=m.recording
      locked.value=!!m.locked}
    else if(m.type==='hand'){if(m.name!==myName())toast(m.name+(m.up?' raised their hand ✋':' lowered their hand'))}
    else if(m.type==='reaction'){if(m.name!==myName())floatReaction(m.emoji)}
    else if(m.type==='caption'){if(m.name!==myName())showCaption(m.name,m.text)}
    else if(m.type==='recording'){recording.value=!!m.on
      toast(m.on?('🔴 '+(m.by||'Host')+' started recording'):('Recording stopped'))}
    else if(m.type==='force_mute'){if(!muted.value)toggleMic();toast('The host muted you 🔇')}
    else if(m.type==='locked'){wsIntentional=true;msg.value=m.message||'This room is locked.'}
    else if(m.type==='removed'){wsIntentional=true;delete sessionStorage[resumeKey()]
      stopCC();pc?.close();ws.close()
      localStream?.getTracks().forEach(t=>t.stop());tiles.length=0;side.value=''
      knockQueue.length=0;presenceCount.value=null;waitingGuests.value=null
      view.value='home';msg.value=m.message||'You were removed from the meeting.'
      history.replaceState(null,'','/');loadRooms()}
    else if(m.type==='error'){wsIntentional=true;msg.value=m.message||'This room does not exist.';ws.close()}
    else if(m.type==='room_closed'){wsIntentional=true;msg.value=m.message||'This room was deleted.'
      pc?.close();ws.close();view.value='home';history.replaceState(null,'','/');loadRooms()}}}
function enqueueKnock(g){if(!g)return;const guest_id=g.guest_id??g.id
  if(guest_id==null||knockQueue.some(k=>k.guest_id===guest_id))return
  knockQueue.push({guest_id,name:g.name||'Guest'})}
function pushChat(msgs){let fresh=0
  for(const m of msgs){if(!m||typeof m.text!=='string')continue
    chat.push({name:m.name||'Guest',text:m.text});if(m.name!==myName())fresh++}
  if(chat.length>500)chat.splice(0,chat.length-500) // cap DOM/memory in huge rooms
  if(side.value!=='chat')unread.value+=fresh}
function decide(accept,g){const target=g||knockQueue[0];if(!target)return
  const i=knockQueue.findIndex(k=>k.guest_id===target.guest_id)
  if(i>=0)knockQueue.splice(i,1)
  wsSend({type:'decide',guest_id:target.guest_id,accept})}
function decideAll(accept){const n=knockQueue.length;if(!n)return
  knockQueue.length=0
  wsSend({type:'decide_all',accept}) // one batch message, server admits/rejects all
  toast((accept?'Accepted ':'Rejected ')+n+' waiting guest'+(n===1?'':'s'))}
let iceServers=[{urls:['stun:stun.l.google.com:19302','stun:stun1.l.google.com:19302']}],turnConfigured=false
async function loadIce(){try{const c=await(await fetch('/config')).json()
  if(c.iceServers?.length)iceServers=c.iceServers;turnConfigured=!!c.turn_configured}catch(_){}}
async function startCall(){inCall=true;view.value='call';await nextTick();await loadIce()
  const relay=new URLSearchParams(location.search).get('ice')==='relay'
  pc=new RTCPeerConnection({iceServers,iceTransportPolicy:relay?'relay':'all'})
  pc.oniceconnectionstatechange=()=>{
    if(pc.iceConnectionState==='failed'){
      // One ICE restart attempt (network switch / cut recovery);
      // renegotiation rides the data channel, so it only helps if
      // the channel is still open. Full recovery after a hard cut
      // is reload/rejoin — signaling auto-reconnects either way.
      if(!iceRestartTried&&pc.restartIce&&dc?.readyState==='open'){
        iceRestartTried=true;iceMsg.value='Connection failed — trying ICE restart…'
        try{pc.restartIce();negotiateFn&&negotiateFn().catch(()=>{})}catch(_){}}
      else iceMsg.value='Connection failed (ICE). Media is UDP direct to the server; hotspot/strict NAT needs TURN. '+
        (turnConfigured?'TURN is configured — check coturn is running and UDP 3478 + relay ports are open.'
                       :'No TURN configured on server — start coturn and set TURN_URLS (see README).')}
    else if(pc.iceConnectionState==='connected'||pc.iceConnectionState==='completed')iceMsg.value=''
    else if(pc.iceConnectionState==='disconnected')iceMsg.value='Connection interrupted — trying to reconnect…'}
  dc=pc.createDataChannel('control');let answerCb=null
  dc.onopen=()=>{sendState();if(weak.value)toggleWeak()} // resend after (re)connect
  dc.onmessage=e=>{const m=JSON.parse(e.data)
    if(m.type==='offer')handleOffer(m)
    else if(m.type==='answer'&&answerCb){answerCb(m);answerCb=null}
    else if(m.type==='dynacast')applyDynacast(m)
    else if(m.type==='active_speaker')speaking.value='p'+m.id+'-'}
  const audio=localStream.getAudioTracks()[0],video=localStream.getVideoTracks()[0]
  if(audio)audioSender=pc.addTransceiver(audio,{direction:'sendonly',streams:[new MediaStream([audio])]}).sender
  if(video){const tr=pc.addTransceiver(video,{direction:'sendonly',streams:[new MediaStream([video])],
    sendEncodings:[{rid:'l',scaleResolutionDownBy:4,maxBitrate:150000},
      {rid:'m',scaleResolutionDownBy:2,maxBitrate:500000},{rid:'h',maxBitrate:1500000}]})
    videoSender=tr.sender}
  tiles.push({key:'me',label:(name.value||'You')+' (You)',stream:localStream,mirror:true})
  pc.ontrack=e=>{const sid=e.streams[0]?.id||''
    if(e.track.kind==='audio'){const a=new Audio();a.srcObject=new MediaStream([e.track]);a.autoplay=true
      remoteAudios.push(a);if(selSpeaker.value&&a.setSinkId)a.setSinkId(selSpeaker.value).catch(()=>{})
      e.track.onended=()=>{remoteAudios=remoteAudios.filter(x=>x!==a)};return}
    const key=sid||e.track.id,kind=sid.split('-').pop()
    const ex=tiles.find(t=>t.key===key)
    if(ex)ex.stream=new MediaStream([e.track])
    else tiles.push({key,label:kind==='screen'?'Screen':'Participant',stream:new MediaStream([e.track])})}
  const offer=await pc.createOffer();await pc.setLocalDescription(offer)
  offer.sdp=offer.sdp.replace(/a=fmtp:111 /,'a=fmtp:111 useinbandfec=1;usedtx=1;')
  const r=await fetch('/join',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({room:room.value,name:name.value||'Guest',join_token:joinToken,offer})})
  if(!r.ok){const j=await r.json().catch(()=>({}));msg.value=j.message||('Join failed '+r.status)
    view.value='lobby';return}
  const j=await r.json();await pc.setRemoteDescription(j.answer)
  negotiateFn=async()=>{const o=await pc.createOffer();await pc.setLocalDescription(o)
    const ans=await new Promise(rs=>{answerCb=rs;dc.send(JSON.stringify(o))})
    await pc.setRemoteDescription(ans)}
  async function handleOffer(m){await pc.setRemoteDescription(m)
    const ans=await pc.createAnswer();await pc.setLocalDescription(ans);dc.send(JSON.stringify(ans))}
  clearInterval(statsTimer);statsTimer=setInterval(showStats,2000)}
async function applyDynacast(m){if(!videoSender)return;const p=videoSender.getParameters()
  p.encodings.forEach(e=>e.active=m.active.includes(e.rid))
  try{await videoSender.setParameters(p)}catch(_){}}
function sendState(){const s={type:'state',muted:muted.value,camera_off:camOff.value,screen:!!screenStream}
  ws?.send(JSON.stringify(s));if(dc?.readyState==='open')dc.send(JSON.stringify(s))}
async function shareScreen(){
  if(screenStream){screenStream.getTracks().forEach(t=>t.stop());screenStream=null;sendState();return}
  try{screenStream=await navigator.mediaDevices.getDisplayMedia({video:{frameRate:15}})}
  catch(e){iceMsg.value='Screen share unavailable: '+(e.message||e);return}
  const track=screenStream.getVideoTracks()[0];track.contentHint='detail'
  dc.send(JSON.stringify({type:'publish',kind:'screen'}))
  pc.addTransceiver(track,{direction:'sendonly',streams:[new MediaStream([track])],
    sendEncodings:[{maxBitrate:1200000,maxFramerate:15}]})
  await negotiateFn();sendState();track.onended=()=>{screenStream=null;sendState()}}
function toggleWeak(){if(dc?.readyState==='open')dc.send(JSON.stringify({type:'weak',budget_kbps:weak.value?90:4000}))
  if(videoSender){const p=videoSender.getParameters()
    p.encodings.forEach(e=>e.maxBitrate=weak.value?80000:(e.rid==='h'?1500000:e.rid==='m'?500000:150000))
    videoSender.setParameters(p).catch(()=>{})}}
function sendChat(){if(!chatIn.value.trim())return
  ws.send(JSON.stringify({type:'chat',text:chatIn.value}));chatIn.value=''}
async function showStats(){if(!pc)return;const s=await pc.getStats();const out=[]
  s.forEach(r=>{if(r.type==='inbound-rtp')out.push(
    `${r.kind} ${(r.bytesReceived/1024).toFixed(0)}KB lost=${r.packetsLost} jitter=${((r.jitter||0)*1000).toFixed(0)}ms`)
    if(r.type==='candidate-pair'&&r.state==='succeeded')out.push(`rtt=${((r.currentRoundTripTime||0)*1000).toFixed(0)}ms`)})
  stats.value=out.join(' · ')}
function toggleHand(){handUp.value=!handUp.value;wsSend({type:'hand',up:handUp.value})}
function floatReaction(emoji){const id=++floatId
  floating.push({id,emoji,left:8+Math.random()*84})
  setTimeout(()=>{const i=floating.findIndex(f=>f.id===id);if(i>=0)floating.splice(i,1)},3000)}
function sendReaction(emoji){reactOpen.value=false;wsSend({type:'reaction',emoji});floatReaction(emoji)}
function showCaption(nm,text){if(!text)return;caption.value={name:nm,text}
  clearTimeout(captionTimer);captionTimer=setTimeout(()=>caption.value=null,5000)}
function stopCC(){ccOn.value=false;try{recog?.stop()}catch(_){}recog=null}
function toggleCC(){
  if(ccOn.value){stopCC();return}
  const SR=window.SpeechRecognition||window.webkitSpeechRecognition
  if(!SR){toast('Captions not supported in this browser (try Chrome)');return}
  recog=new SR();recog.continuous=true;recog.interimResults=true
  recog.lang=navigator.language||'en-US'
  recog.onresult=e=>{for(let i=e.resultIndex;i<e.results.length;i++){
    const text=e.results[i][0].transcript.trim();if(!text)continue
    if(e.results[i].isFinal){wsSend({type:'caption',text,final:true});showCaption(myName(),text)}
    else if(Date.now()-lastInterim>500){lastInterim=Date.now()
      wsSend({type:'caption',text,final:false});showCaption(myName(),text)}}}
  recog.onerror=e=>{if(e.error==='not-allowed'||e.error==='service-not-allowed'){
    toast('Caption mic permission denied');stopCC()}}
  recog.onend=()=>{if(ccOn.value){try{recog.start()}catch(_){}}} // Chrome stops periodically
  try{recog.start();ccOn.value=true;toast('Captions on')}catch(_){toast('Captions failed to start')}}
function toggleRecord(){
  if(!isHost.value){toast('Only the host can record this meeting');return}
  if(recorder){try{recorder.stop()}catch(_){}return}
  if(!window.MediaRecorder){toast('Recording not supported in this browser');return}
  // Video: screen share wins, else own camera, else first remote tile.
  const remoteVideo=tiles.find(t=>t.key!=='me')?.stream?.getVideoTracks()[0]
  const videoTrack=screenStream?.getVideoTracks()[0]
    ||localStream?.getVideoTracks()[0]||remoteVideo
  // Audio: mix own mic + every remote audio stream into one track.
  let audioTrack=null
  try{
    const ctx=new (window.AudioContext||window.webkitAudioContext)()
    const dest=ctx.createMediaStreamDestination()
    const add=stream=>{if(stream?.getAudioTracks().length)
      ctx.createMediaStreamSource(stream).connect(dest)}
    add(localStream)
    for(const a of remoteAudios)add(a.srcObject)
    audioTrack=dest.stream.getAudioTracks()[0]
    recorderCtx=ctx
  }catch(_){audioTrack=localStream?.getAudioTracks()[0]}
  const tracks=[videoTrack,audioTrack].filter(Boolean)
  if(!tracks.length){toast('Nothing to record — no camera/mic');return}
  const mime=['video/webm;codecs=vp9,opus','video/webm;codecs=vp8,opus','video/webm','']
    .find(m=>!m||MediaRecorder.isTypeSupported(m))
  try{recorder=new MediaRecorder(new MediaStream(tracks),mime?{mimeType:mime}:undefined)}
  catch(e){toast('Recording unavailable: '+(e.message||e));return}
  recChunks=[];recorder.ondataavailable=e=>{if(e.data.size)recChunks.push(e.data)}
  recorder.onstop=()=>{recorder=null;recording.value=false
    wsSend({type:'record',on:false})
    try{recorderCtx?.close()}catch(_){}recorderCtx=null
    const blob=new Blob(recChunks,{type:'video/webm'})
    const a=document.createElement('a');a.href=URL.createObjectURL(blob)
    a.download='meet-'+room.value+'-'+new Date().toISOString().slice(0,19).replace(/[:T]/g,'-')+'.webm'
    a.click();setTimeout(()=>URL.revokeObjectURL(a.href),5000);toast('Recording downloaded')}
  recorder.start(1000);recording.value=true
  wsSend({type:'record',on:true}) // REC indicator for every participant
  toast('🔴 Recording… tap ⏺ again to stop & download')}
function toggleFullscreen(){try{
  if(document.fullscreenElement)document.exitFullscreen()
  else document.documentElement.requestFullscreen()}catch(_){toast('Fullscreen unavailable')}}
async function togglePiP(){try{
  if(document.pictureInPictureElement){await document.exitPictureInPicture();return}
  const vids=[...document.querySelectorAll('#grid .tile video')]
  const v=vids.find(v=>v.srcObject&&v.srcObject!==localStream&&v.videoWidth)||vids[0]
  if(v?.requestPictureInPicture)await v.requestPictureInPicture()
  else toast('Picture-in-picture unavailable')}catch(_){toast('Picture-in-picture unavailable')}}
const isSelf=p=>p.name===myName()||(isHost.value&&p.host)
function muteAll(){wsSend({type:'mute_all'});toast('Muted everyone')}
function toggleLock(){locked.value=!locked.value;wsSend({type:'lock',locked:locked.value})
  toast(locked.value?'Room locked 🔒':'Room unlocked')}
function removeParticipant(p){if(confirm('Remove '+p.name+' from the meeting?')){
  wsSend({type:'remove',id:p.id});toast('Removed '+p.name)}}
const tileHand=t=>t.key==='me'?handUp.value
  :!!people.value.find(p=>p.name===t.label&&p.hand)
async function openSettings(){settingsOpen.value=true
  try{const devs=await navigator.mediaDevices.enumerateDevices()
    const pick=(kind,label)=>devs.filter(d=>d.kind===kind)
      .map((d,i)=>({id:d.deviceId,label:d.label||label+' '+(i+1)}))
    cams.value=pick('videoinput','Camera');mics.value=pick('audioinput','Microphone')
    speakers.value=pick('audiooutput','Speaker')
    selCam.value=localStream?.getVideoTracks()[0]?.getSettings().deviceId||cams.value[0]?.id||''
    selMic.value=localStream?.getAudioTracks()[0]?.getSettings().deviceId||mics.value[0]?.id||''
  }catch(e){toast('Could not list devices: '+(e.message||e))}}
async function applyDevice(kind,deviceId){
  if(!deviceId)return
  try{const s=await navigator.mediaDevices.getUserMedia(kind==='video'
      ?{video:{deviceId:{exact:deviceId},width:{ideal:1280},height:{ideal:720}}}
      :{audio:{deviceId:{exact:deviceId},echoCancellation:true,noiseSuppression:true}})
    const track=s.getTracks()[0]
    track.enabled=kind==='video'?!camOff.value:!muted.value
    localStream?.getTracks().filter(t=>t.kind===kind).forEach(t=>{localStream.removeTrack(t);t.stop()})
    localStream?.addTrack(track)
    const sender=kind==='video'?videoSender:audioSender
    if(sender)await sender.replaceTrack(track)
    else if(pc){const tr=pc.addTransceiver(track,{direction:'sendonly',streams:[new MediaStream([track])]})
      if(kind==='video')videoSender=tr.sender;else audioSender=tr.sender
      if(negotiateFn)await negotiateFn()}
    const me=tiles.find(t=>t.key==='me');if(me)me.stream=new MediaStream(localStream.getTracks())
    const p=document.getElementById('preview');if(p)p.srcObject=localStream
    toast((kind==='video'?'Camera':'Microphone')+' switched')
  }catch(e){toast('Device switch failed: '+(e.message||e))}}
async function applySpeaker(){if(!selSpeaker.value)return
  let ok=0;for(const a of remoteAudios){try{await a.setSinkId(selSpeaker.value);ok++}catch(_){}}
  toast(ok||!remoteAudios.length?'Speaker set':'Speaker switch not supported here')}
function onKey(e){
  if(e.key==='Escape'){settingsOpen.value=false;side.value='';reactOpen.value=false;return}
  if(view.value!=='call'||e.metaKey||e.ctrlKey||e.altKey)return
  const t=e.target;if(t.matches?.('input,textarea,select,[contenteditable]'))return
  const k=e.key.toLowerCase()
  if(k==='m')toggleMic();else if(k==='e')toggleCam();else if(k==='h')toggleHand()
  else if(k==='c')toggleCC();else if(k==='f')toggleFullscreen()}
const leave=()=>{wsIntentional=true;clearTimeout(reconnectTimer);delete sessionStorage[resumeKey()]
  if(recorder){try{recorder.stop()}catch(_){}}stopCC();pc?.close();ws?.close();location.href='/'}
function setSrc(el,tile){if(el&&el.srcObject!==tile.stream)el.srcObject=tile.stream}
</script>
<template>
<header v-if="view==='home'" id="appbar"><span class="logo">🎥 <b>Meet</b></span>
 <span class="clock">{{clock}}</span></header>
<section v-if="view==='home'" id="home">
 <div><h1>Video calls, light and fast.</h1>
 <p>Separate audio, video and screen channels. Audio keeps going even when video can't.</p>
 <div class="row"><button class="primary" :disabled="busy==='new'" @click="newMeeting">
   {{busy==='new'?'Creating…':'＋ New meeting'}}</button></div>
 <div class="row"><label class="sr" for="codeIn">Meeting code or link</label>
 <input id="codeIn" v-model="codeIn" placeholder="Enter a code or link" size="28"
   autocomplete="off" autocapitalize="none" @keyup.enter="joinByCode">
 <button class="ghost" @click="joinByCode">Join</button></div>
 <p v-if="msg" class="err" role="alert">{{msg}}</p></div>
 <div class="hero"><div class="previewcard">
   <div class="mocktile big">🧑‍💻<span>You</span></div>
   <div class="mocktile">👩<span>Guest</span></div>
   <div class="mocktile">🧑<span>Guest</span></div>
   <div class="mockbar"><i>🎤</i><i>🎥</i><i class="end">📞</i></div>
  </div><p class="herocap">Create a link, share it, admit guests — that's it.</p></div>
 <div id="rooms">
  <div class="row" style="justify-content:space-between"><h2>Rooms <span v-if="!roomsLoading" class="countpill">{{fmtNum(roomsCount)}}/{{fmtNum(roomsMax)}}</span></h2>
   <button class="ghost" @click="loadRooms">↻ Refresh</button></div>
  <p v-if="roomsErr" class="err" role="alert">{{roomsErr}}
   <button class="ghost small" @click="loadRooms">Retry</button></p>
  <p v-if="roomsLoading" aria-live="polite" style="color:#5f6368">Loading rooms…</p>
  <p v-else-if="!rooms.length" style="color:#5f6368">No rooms yet. Create a new meeting above —
   only rooms created here can be joined.</p>
  <div v-for="r in rooms" :key="r.code" class="roomrow">
   <div class="roommeta"><b>{{r.code}} <span v-if="r.locked" title="Locked">🔒</span></b>
    <span>{{fmtTime(r.created_at)}} · {{fmtNum(roomParticipants(r))}}/{{fmtNum(roomCapacity(r))}} in call<template v-if="roomWaiting(r)!==null"> · {{fmtNum(roomWaiting(r))}} waiting</template> · host {{r.host}}</span></div>
   <button class="primary" @click="room=r.code;isHost=false;
     history.replaceState(null,'','/room/'+r.code);enterRoom(r.code)">Join</button>
   <button class="danger" :disabled="busy==='del:'+r.code||!hostTokens[r.code]"
     :title="hostTokens[r.code]?'Delete this room':'Only the host who created it (in this browser) can delete it'"
     @click="deleteRoom(r.code)">{{busy==='del:'+r.code?'Deleting…':'Delete'}}</button>
  </div>
 </div>
</section>
<section v-else-if="view==='lobby'" id="lobby">
 <div class="previewwrap"><video id="preview" autoplay muted playsinline></video>
  <span class="label">{{name||'You'}}</span>
  <div class="previewctl">
   <button class="toggle" :class="{off:muted}" @click="toggleMic" title="Mic"
     :aria-label="muted?'Unmute microphone':'Mute microphone'" :aria-pressed="muted">🎤</button>
   <button class="toggle" :class="{off:camOff}" @click="toggleCam" title="Camera"
     :aria-label="camOff?'Turn camera on':'Turn camera off'" :aria-pressed="camOff">🎥</button>
   <button class="toggle" @click="openSettings" title="Settings" aria-label="Settings">⚙</button></div></div>
 <div class="joincard"><h2>{{isHost?'You are the host':'Ready to join?'}}</h2>
 <p v-if="isHost" style="color:#5f6368;margin:0">Your meeting — join straight in, no approval needed. Guests who open the link will ask you.</p>
 <div class="row"><label class="sr" for="nameIn">Your name</label>
 <input id="nameIn" v-model="name" placeholder="Your name" size="24" autocomplete="name"></div>
 <p style="color:#5f6368" aria-live="polite">{{msg}}</p>
 <div v-if="mediaErr" class="err" role="alert"><p style="margin:0 0 10px">{{mediaErr}}</p>
  <div class="row" style="margin:0"><button class="ghost" @click="retryMedia">↻ Retry camera/mic</button>
  <button class="ghost" @click="mediaErr=''">Join without camera/mic</button></div></div>
 <button class="primary" @click="askToJoin">{{isHost?'Join now':'Ask to join'}}</button>
 <div class="row"><span>{{room}}</span><button class="ghost" @click="copyLink">Copy link</button>
 <a href="/">← All rooms</a></div></div>
</section>
<section v-else id="call">
 <div id="topbar"><span class="clock">{{clock}}<span v-if="locked"> 🔒</span>
   <span v-if="recording" class="recbadge" role="status">● REC recording</span></span>
  <span v-if="isHost" class="hostctl">
   <button class="ghost small" @click="muteAll">Mute all</button>
   <button class="ghost small" @click="toggleLock">{{locked?'🔓 Unlock':'🔒 Lock'}}</button></span>
  <label class="weak"><input type="checkbox" v-model="weak" @change="toggleWeak"> Weak network test</label></div>
 <div id="stage">
 <div id="grid"><div v-for="t in tiles" :key="t.key" class="tile"
   :class="{speaking:speaking&&t.key.startsWith(speaking)}">
  <video autoplay playsinline :muted="t.mirror" :ref="el=>setSrc(el,t)"
    :style="t.mirror?'transform:scaleX(-1)':''"></video>
  <span v-if="t.key==='me'&&camOff" class="tileoff" aria-hidden="true">🎥</span>
  <span class="label">{{t.label}}</span>
  <span v-if="tileHand(t)" class="handico">✋</span>
  <span v-if="t.key==='me'&&muted" class="muteico">🔇</span></div></div>
 <div id="reactions"><span v-for="f in floating" :key="f.id" class="floaty"
   :style="{left:f.left+'%'}">{{f.emoji}}</span></div>
 <div v-if="caption" id="captionbar" aria-live="polite"><b>{{caption.name}}:</b> {{caption.text}}</div>
 </div>
 <div v-if="connState==='reconnecting'" class="err" role="alert" style="margin:0 10px">
  Connection lost — reconnecting automatically… chat/presence paused, media may continue.</div>
 <div v-if="iceMsg" class="err" role="alert" style="margin:0 10px">{{iceMsg}}</div>
 <div id="stats">{{stats}}</div>
 <div id="bottombar">
  <div class="zone left"><span>{{clock}} &nbsp;|&nbsp; {{room}}</span>
   <button class="ghost small" @click="copyLink">Copy link</button></div>
  <div class="zone center">
   <button class="ctl" :class="{off:muted}" @click="toggleMic" title="Mic (m)"
     :aria-label="muted?'Unmute microphone':'Mute microphone'" :aria-pressed="muted">🎤</button>
   <button class="ctl" :class="{off:camOff}" @click="toggleCam" title="Camera (e)"
     :aria-label="camOff?'Turn camera on':'Turn camera off'" :aria-pressed="camOff">🎥</button>
   <button class="ctl" @click="shareScreen" title="Share screen" aria-label="Share screen">🖥</button>
   <button class="ctl" :class="{on:handUp}" @click="toggleHand" title="Raise hand (h)" aria-label="Raise hand (h)">✋</button>
   <span class="reactwrap">
    <button class="ctl" @click="reactOpen=!reactOpen" title="Reactions" aria-label="Reactions">😀</button>
    <span v-if="reactOpen" class="picker">
     <button v-for="e in ['👍','👏','😂','❤️','🎉']" :key="e" @click="sendReaction(e)">{{e}}</button>
    </span></span>
   <button class="ctl cc" :class="{on:ccOn}" @click="toggleCC" title="Captions (c)" aria-label="Captions (c)">CC</button>
   <button v-if="isHost" class="ctl" :class="{recording}" @click="toggleRecord"
     :title="recording?'Stop recording':'Record meeting'"
     :aria-label="recording?'Stop recording':'Record meeting'" :aria-pressed="recording">⏺</button>
   <button class="ctl" @click="toggleFullscreen" title="Fullscreen (f)" aria-label="Fullscreen (f)">⛶</button>
   <button v-if="pipOk" class="ctl" @click="togglePiP" title="Picture-in-picture">🗔</button>
   <button class="ctl" @click="openSettings" title="Settings" aria-label="Settings">⚙</button>
   <button class="ctl leave" @click="leave" title="Leave" aria-label="Leave">📞</button></div>
  <div class="zone right">
   <button class="ctl badgewrap" @click="side=side==='people'?'':'people'" title="People"
     :aria-label="'People, '+participantCount+' in call'">👥
     <span v-if="isHost&&knockQueue.length" class="badge waitingbadge">{{fmtNum(knockQueue.length)}}</span>
     <span v-else-if="participantCount" class="badge">{{participantCount}}</span></button>
   <button class="ctl badgewrap" @click="side=side==='chat'?'':'chat';unread=0" title="Chat"
     :aria-label="'Chat'+(unread?', '+unread+' unread':'')">💬
     <span v-if="unread" class="badge">{{unread}}</span></button></div>
 </div>
</section>
<button v-if="isHost&&knockQueue.length" id="knock" class="knocktoast"
  @click="side='people'" role="status"
  :aria-label="knockQueue.length+' waiting to join. Open people panel to admit.'">
 <span class="avatar">{{(knockQueue[0].name||'?')[0].toUpperCase()}}</span>
 <span class="knocktext"><b>{{knockQueue.length===1?knockQueue[0].name+' wants to join'
   :fmtNum(knockQueue.length)+' people waiting to join'}}</b>
  <small>Tap to review in People</small></span>
 <span class="knockcount">{{fmtNum(knockQueue.length)}}</span></button>
<aside v-if="side" id="side">
 <div class="row" style="justify-content:space-between"><b>{{side==='chat'?'Chat':'People'}}</b>
 <button class="ghost" @click="side=''">✕</button></div>
 <div v-if="side==='people'" id="peoplepanel">
  <div class="peoplehead"><span class="bignum">{{fmtNum(participantCount)}}</span>
   <span class="peoplecap">/ {{fmtNum(MAX_PARTICIPANTS)}} participants</span></div>
  <div v-if="isHost&&knockQueue.length" class="waitingbox">
   <div class="row" style="justify-content:space-between;margin:0">
    <b>Waiting to join ({{fmtNum(knockQueue.length)}})</b></div>
   <div class="row" style="margin:8px 0">
    <button class="primary small" @click="decideAll(true)">Allow all</button>
    <button class="ghost small" @click="decideAll(false)">Reject all</button></div>
   <div id="waitinglist">
    <div v-for="g in knockQueue.slice(0,100)" :key="g.guest_id" class="person">
     <span class="avatar small">{{(g.name||'?')[0].toUpperCase()}}</span>
     <span class="pname">{{g.name}}</span>
     <button class="primary small" @click="decide(true,g)">Accept</button>
     <button class="ghost small" @click="decide(false,g)">Reject</button>
    </div>
    <p v-if="knockQueue.length>100" class="peoplenote">
     and {{fmtNum(knockQueue.length-100)}} more — Allow all admits everyone</p>
   </div></div>
  <p v-else-if="hasWaitingInfo" class="waiting">⏳ {{fmtNum(waitingCount)}} waiting to join</p>
  <p v-if="presenceCount!==null&&presenceCount>people.length" class="peoplenote">
   {{fmtNum(people.length)}} listed below.</p>
  <div class="peoplesearch"><label class="sr" for="peopleSearch">Search people</label>
   <input id="peopleSearch" v-model="peopleSearch" type="search" placeholder="Search people…"
    autocomplete="off">
   <button v-if="peopleSearch" class="ghost small" @click="peopleSearch=''">Clear</button></div>
  <p v-if="peopleSearch" class="peoplenote" aria-live="polite">
   {{fmtNum(filteredPeople.length)}} match{{filteredPeople.length===1?'':'es'}}</p>
  <div id="peoplelist">
  <p v-if="!people.length" style="color:#5f6368">No one here yet.</p>
  <p v-else-if="!filteredPeople.length" style="color:#5f6368">
   No one matches “{{peopleSearch}}”.</p>
  <div v-for="p in visiblePeople" :key="p.id||p.name" class="person">
   <span class="avatar small">{{(p.name||'?')[0].toUpperCase()}}</span>
   <span class="pname">{{p.name}}<span v-if="isSelf(p)"> (You)</span>
    <span v-if="p.host" title="Host"> 👑</span></span>
   <span class="picons"><span v-if="p.hand" title="Hand raised">✋</span>
    <span :title="p.muted?'Muted':'Mic on'">{{p.muted?'🔇':'🎤'}}</span>
    <span :title="p.camera_off?'Camera off':'Camera on'">{{p.camera_off?'🚫':'🎥'}}</span></span>
   <button v-if="isHost&&!p.host&&!isSelf(p)" class="danger small"
     @click="removeParticipant(p)">Remove</button>
  </div></div>
  <p v-if="hiddenPeople" class="peoplenote">
   and {{fmtNum(hiddenPeople)}} more — refine search</p>
 </div>
 <template v-else><div id="chatlog">
  <p v-if="!chat.length" style="color:#5f6368">No messages yet. Say hello 👋</p>
  <div v-for="(m,i) in chat" :key="i"><b>{{m.name}}</b> {{m.text}}</div></div>
 <div class="row"><label class="sr" for="chatIn">Chat message</label>
 <input id="chatIn" v-model="chatIn" placeholder="Send a message" style="flex:1" @keyup.enter="sendChat">
 <button class="primary" @click="sendChat">Send</button></div></template>
</aside>
<div v-if="settingsOpen" id="modal" role="dialog" aria-modal="true" aria-label="Settings" @click.self="settingsOpen=false">
 <div class="card"><div class="row" style="justify-content:space-between;margin-top:0">
  <b>Settings</b><button class="ghost" @click="settingsOpen=false">✕</button></div>
  <label>Camera
   <select v-if="cams.length" v-model="selCam" @change="applyDevice('video',selCam)">
    <option v-for="d in cams" :key="d.id" :value="d.id">{{d.label}}</option></select>
   <span v-else class="none">No camera found</span></label>
  <label>Microphone
   <select v-if="mics.length" v-model="selMic" @change="applyDevice('audio',selMic)">
    <option v-for="d in mics" :key="d.id" :value="d.id">{{d.label}}</option></select>
   <span v-else class="none">No microphone found</span></label>
  <label>Speaker
   <select v-if="speakers.length" v-model="selSpeaker" @change="applySpeaker">
    <option value="">System default</option>
    <option v-for="d in speakers" :key="d.id" :value="d.id">{{d.label}}</option></select>
   <span v-else class="none">Speaker selection not available</span></label>
  <p class="none">Shortcuts: m mute · e camera · h hand · c captions · f fullscreen</p>
 </div>
</div>
<div v-if="toastMsg" id="toast" role="status">{{toastMsg}}</div>
</template>
