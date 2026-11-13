// Included in the pinned extension's client module. Keep one actor per file:
// cancellation releases the caller, while in-flight native RPCs drain before
// reclamation. It never aborts another client's IO runtime.
use std::sync::{Condvar, atomic::{AtomicBool, Ordering}};
use std::ffi::{CStr, CString};
use std::os::raw::c_char;

struct CsparkStatus {
    done: bool,
    result: Result<(), String>,
    owned: bool,
    file_id: u64,
    uncertain: bool,
    drained: bool,
}
struct CsparkControl {
    status: Mutex<CsparkStatus>,
    changed: Condvar,
    cancelled: AtomicBool,
}
enum CsparkCommand { Write(Bytes), Close }
pub struct CsparkWriter {
    control: Arc<CsparkControl>,
    commands: tokio::sync::mpsc::UnboundedSender<CsparkCommand>,
    error: Mutex<CString>,
}
impl CsparkControl {
    fn complete(&self, result: Result<(), String>) {
        let mut state=self.status.lock().unwrap();
        state.done=true;state.result=result;self.changed.notify_all();
    }
    fn wait(&self) -> Result<(), String> {
        let mut state=self.status.lock().unwrap();
        while !state.done && !self.cancelled.load(Ordering::Acquire) {
            state=self.changed.wait(state).unwrap();
        }
        if self.cancelled.load(Ordering::Acquire) {return Err("HDFS result cancelled; native operation is draining".into());}
        state.result.clone()
    }
}
impl CsparkWriter {
    fn wait(&self) -> i32 {
        match self.control.wait() {
            Ok(())=>0,
            Err(e)=>{*self.error.lock().unwrap()=CString::new(e.replace('\0'," ")).unwrap();-1}
        }
    }
    fn send(&self, command: CsparkCommand) -> i32 {
        {let mut s=self.control.status.lock().unwrap();s.done=false;}
        if self.commands.send(command).is_err() {
            self.control.complete(Err("HDFS result writer already drained".into()));
        }
        self.wait()
    }
}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_new(url:*const c_char, config:*const c_char, user:*const c_char, path:*const c_char)->*mut CsparkWriter {
    let text=|p:*const c_char|{let s=unsafe{CStr::from_ptr(p)}.to_string_lossy().into_owned();if s.is_empty(){None}else{Some(s)}};
    let control=Arc::new(CsparkControl{status:Mutex::new(CsparkStatus{done:false,result:Ok(()),owned:false,file_id:0,uncertain:false,drained:false}),changed:Condvar::new(),cancelled:AtomicBool::new(false)});
    let (tx,mut rx)=tokio::sync::mpsc::unbounded_channel();
    let result=Box::new(CsparkWriter{control:control.clone(),commands:tx,error:Mutex::new(CString::new("").unwrap())});
    let url=text(url);let config=text(config);let user=text(user);let path=text(path).unwrap_or_default();
    match shared_runtime() {
        Err(e)=>{control.complete(Err(e.to_string()));control.status.lock().unwrap().drained=true;},
        Ok(rt)=>{
            rt.spawn(async move {
                let outcome:Result<(),String>=async {
                    let client=BridgeClient::connect(url,config,user).map_err(|e|e.to_string())?;
                    if control.cancelled.load(Ordering::Acquire){return Err("cancelled before CREATE".into());}
                    // Reject a known preexisting file without dispatching CREATE.
                    // A later CREATE error (including AlreadyExists after an RPC
                    // retry) is ambiguous and must keep its cleanup responsibility.
                    match client.inner.get_file_info(&path).await {
                        Ok(_)=>return Err("HDFS candidate already exists before CREATE".into()),
                        Err(HdfsError::FileNotFound(_))=>{},
                        Err(error)=>return Err(error.to_string()),
                    }
                    if control.cancelled.load(Ordering::Acquire){return Err("cancelled before CREATE".into());}
                    let options=WriteOptions::default().overwrite(false).create_parent(true);
                    control.status.lock().unwrap().uncertain=true;
                    let mut writer=client.inner.create(&path,options).await.map_err(|e|e.to_string())?;
                    {let mut state=control.status.lock().unwrap();state.file_id=writer.cspark_file_id();state.owned=true;state.uncertain=false;}
                    control.complete(Ok(()));
                    while let Some(command)=rx.recv().await {
                        if control.cancelled.load(Ordering::Acquire){break;}
                        match command {
                            CsparkCommand::Write(bytes)=>{
                                let outcome=writer.write_bytes(bytes).await.map(|_|()).map_err(|e|e.to_string());
                                control.complete(outcome.clone());outcome?;
                            },
                            CsparkCommand::Close=>{
                                writer.close().await.map_err(|e|e.to_string())?;
                                control.complete(Ok(()));return Ok(());
                            }
                        }
                    }
                    // Closing after cancellation also drains late CREATE/write.
                    // The object remains private and will never be published.
                    writer.close().await.map_err(|e|e.to_string())
                }.await;
                control.complete(outcome);
                control.status.lock().unwrap().drained=true;
                control.changed.notify_all();
            });
        }
    }
    Box::into_raw(result)
}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_ready(p:*mut CsparkWriter)->i32 {unsafe{&*p}.wait()}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_write(p:*mut CsparkWriter,data:*const u8,len:usize)->i32 {
    unsafe{&*p}.send(CsparkCommand::Write(Bytes::copy_from_slice(unsafe{std::slice::from_raw_parts(data,len)})))
}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_close(p:*mut CsparkWriter)->i32 {unsafe{&*p}.send(CsparkCommand::Close)}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_cancel(p:*mut CsparkWriter) {
    let writer=unsafe{&*p};
    {
        // Serialize the predicate update with Condvar::wait's check-and-park.
        // Otherwise cancellation can notify just before the waiter parks.
        let _state=writer.control.status.lock().unwrap();
        writer.control.cancelled.store(true,Ordering::Release);
        writer.control.changed.notify_all();
    }
    let _=writer.commands.send(CsparkCommand::Close);
}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_error(p:*const CsparkWriter)->*const c_char {unsafe{&*p}.error.lock().unwrap().as_ptr()}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_drained(p:*const CsparkWriter)->bool {unsafe{&*p}.control.status.lock().unwrap().drained}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_file_id(p:*const CsparkWriter)->u64 {unsafe{&*p}.control.status.lock().unwrap().file_id}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_owned(p:*const CsparkWriter)->bool {unsafe{&*p}.control.status.lock().unwrap().owned}
#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_free(p:*mut CsparkWriter) {if !p.is_null(){drop(unsafe{Box::from_raw(p)});}}

#[no_mangle]
pub unsafe extern "C" fn cspark_hdfs_uncertain(p:*const CsparkWriter)->bool {unsafe{&*p}.control.status.lock().unwrap().uncertain}

#[cfg(test)]
mod completion_cancellation_contract {
    use super::*;
    use crate::cspark_pipeline_contract::cspark_complete_with_backoff;
    #[test]
    fn cspark_cancel_serializes_with_wait_predicate_to_prevent_lost_wakeup() {
        let control=Arc::new(CsparkControl {
            status:Mutex::new(CsparkStatus {done:false,result:Ok(()),owned:true,file_id:0,uncertain:false,drained:false}),
            changed:Condvar::new(),cancelled:AtomicBool::new(false),
        });
        let (tx,_rx)=tokio::sync::mpsc::unbounded_channel();
        let writer=Arc::new(CsparkWriter {control:control.clone(),commands:tx,error:Mutex::new(CString::new("").unwrap())});
        let predicate=control.status.lock().unwrap();
        let (began,begin)=std::sync::mpsc::channel();let (sent,finished)=std::sync::mpsc::channel();let cancelling=writer.clone();
        let canceller=std::thread::spawn(move || {
            began.send(()).unwrap();
            unsafe {cspark_hdfs_cancel(Arc::as_ptr(&cancelling) as *mut CsparkWriter);}
            sent.send(()).unwrap();
        });
        begin.recv_timeout(std::time::Duration::from_secs(1)).unwrap();
        let notified_while_predicate_locked=finished.recv_timeout(std::time::Duration::from_millis(100)).is_ok();
        drop(predicate); // allow cancellation to acquire the waiter's predicate lock
        if !notified_while_predicate_locked {finished.recv_timeout(std::time::Duration::from_secs(1)).unwrap();}
        canceller.join().unwrap();
        assert!(!notified_while_predicate_locked);
        assert!(control.wait().is_err());
    }
    #[tokio::test(start_paused = true)]
    async fn cspark_complete_cancel_returns_without_dropping_native_close_or_peer() {
        let control=Arc::new(CsparkControl {
            status:Mutex::new(CsparkStatus {done:false,result:Ok(()),owned:true,file_id:0,uncertain:false,drained:false}),
            changed:Condvar::new(),cancelled:AtomicBool::new(false),
        });
        let (tx,_rx)=tokio::sync::mpsc::unbounded_channel();
        let writer=Arc::new(CsparkWriter {control:control.clone(),commands:tx,error:Mutex::new(CString::new("").unwrap())});
        let ready=Arc::new(AtomicBool::new(false));
        let actor_control=control.clone();let actor_ready=ready.clone();
        let actor=tokio::spawn(async move {
            let outcome=cspark_complete_with_backoff(&tokio::runtime::Handle::current(),|| {
                let done=actor_ready.load(Ordering::Acquire);async move {Ok(done)}
            }).await;
            actor_control.complete(outcome.map_err(|e|e.to_string()));
            actor_control.status.lock().unwrap().drained=true;
        });
        tokio::task::yield_now().await;
        let (sent,received)=std::sync::mpsc::channel();let waiting=writer.clone();
        let foreground=std::thread::spawn(move ||sent.send(waiting.wait()).unwrap());
        unsafe {cspark_hdfs_cancel(Arc::as_ptr(&writer) as *mut CsparkWriter);}
        assert_eq!(received.recv_timeout(std::time::Duration::from_secs(1)).unwrap(),-1);
        foreground.join().unwrap();
        assert!(!control.status.lock().unwrap().drained);
        assert!(cspark_complete_with_backoff(&tokio::runtime::Handle::current(),||async {Ok(true)}).await.is_ok());
        ready.store(true,Ordering::Release);
        tokio::time::advance(std::time::Duration::from_millis(10)).await;
        actor.await.unwrap();
        assert!(control.status.lock().unwrap().drained);
        assert!(control.wait().is_err()); // a cancelled result never becomes publishable
    }
}
