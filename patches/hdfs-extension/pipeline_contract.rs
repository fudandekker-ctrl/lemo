// The bootstrap inserts the exact patched Pipeline abort/shutdown methods here.
// Real Tokio task guards prove that returning has released every child task.
use tokio::{sync::mpsc, task::JoinHandle};
use std::sync::{Arc,atomic::{AtomicUsize,Ordering}};
use hdfs_native::HdfsError;
use std::time::Duration;
// CSPARK_EXACT_COMPLETE_METHODS
type Result<T> = std::result::Result<T,HdfsError>;
type WritePacket = bytes::Bytes;
enum WriteStatus { Success, Recover(Vec<usize>,Vec<WritePacket>) }
struct Pipeline {
    packet_sender: mpsc::Sender<WritePacket>,
    ack_listener_handle: JoinHandle<Result<WriteStatus>>,
    packet_sender_handle: JoinHandle<Vec<WritePacket>>,
    heartbeat_handle: JoinHandle<()>,
}
impl Pipeline {
// CSPARK_EXACT_PIPELINE_METHODS
}
struct Guard(Arc<AtomicUsize>);
impl Drop for Guard { fn drop(&mut self) { self.0.fetch_add(1,Ordering::SeqCst); } }
fn pending<T:Send+'static>(count:Arc<AtomicUsize>)->JoinHandle<T> {
    tokio::spawn(async move {let _guard=Guard(count); std::future::pending::<T>().await})
}
fn pipeline(error:bool,count:Arc<AtomicUsize>)->Pipeline {
    let (tx,_)=mpsc::channel(1);
    let ack=if error {tokio::spawn(async { Err(HdfsError::DataTransferError("injected ACK mismatch".into())) })}
            else {pending(count.clone())};
    Pipeline {packet_sender:tx,ack_listener_handle:ack,packet_sender_handle:pending(count.clone()),heartbeat_handle:pending(count)}
}
#[tokio::test]
async fn cspark_pipeline_abort_joins_all_children() {
    let count=Arc::new(AtomicUsize::new(0));let p=pipeline(false,count.clone());
    tokio::task::yield_now().await;p.abort_and_join().await;
    assert_eq!(count.load(Ordering::SeqCst),3);
}
#[tokio::test]
async fn cspark_pipeline_ack_error_joins_sender_and_heartbeat() {
    let count=Arc::new(AtomicUsize::new(0));let p=pipeline(true,count.clone());
    tokio::task::yield_now().await;assert!(p.shutdown().await.is_err());
    assert_eq!(count.load(Ordering::SeqCst),2);
}
#[tokio::test]
async fn cspark_pipeline_normal_shutdown_waits_for_both_tasks() {
    let (tx,_)=mpsc::channel(1);let count=Arc::new(AtomicUsize::new(0));
    let p=Pipeline {packet_sender:tx,ack_listener_handle:tokio::spawn(async {Ok(WriteStatus::Success)}),
        packet_sender_handle:tokio::spawn(async {vec![]}),heartbeat_handle:pending(count.clone())};
    tokio::task::yield_now().await;assert!(matches!(p.shutdown().await,Ok(WriteStatus::Success)));
    assert_eq!(count.load(Ordering::SeqCst),1);
}

#[tokio::test(start_paused = true)]
async fn cspark_complete_first_success_has_no_sleep() {
    let start=tokio::time::Instant::now();
    cspark_complete_with_backoff(&tokio::runtime::Handle::current(),||async {Ok(true)}).await.unwrap();
    assert_eq!(start.elapsed(),Duration::ZERO);
}
#[tokio::test(start_paused = true)]
async fn cspark_complete_short_poll_recovers_without_half_second() {
    let start=tokio::time::Instant::now();let mut calls=vec![];
    cspark_complete_with_backoff(&tokio::runtime::Handle::current(),|| {
        calls.push(start.elapsed().as_millis());let ready=calls.len()==4;
        async move {Ok(ready)}
    }).await.unwrap();
    assert_eq!(calls,vec![0,10,30,70]);
    assert_eq!(start.elapsed(),Duration::from_millis(70));
}
#[tokio::test(start_paused = true)]
async fn cspark_complete_pending_keeps_upstream_total_wait_budget() {
    let start=tokio::time::Instant::now();let mut calls=vec![];
    let result=cspark_complete_with_backoff(&tokio::runtime::Handle::current(),|| {
        calls.push(start.elapsed().as_millis());async {Ok(false)}
    }).await;
    assert!(matches!(result,Err(HdfsError::OperationFailed(_))));
    assert_eq!(start.elapsed(),Duration::from_millis(15500));
    assert_eq!(calls,vec![0,10,30,70,150,310,630,1270,2550,5110,10230]);
}
#[tokio::test(start_paused = true)]
async fn cspark_complete_late_replica_still_has_time_to_finish() {
    let start=tokio::time::Instant::now();
    cspark_complete_with_backoff(&tokio::runtime::Handle::current(),|| {
        let ready=start.elapsed()>=Duration::from_millis(8000);
        async move {Ok(ready)}
    }).await.unwrap();
    assert_eq!(start.elapsed(),Duration::from_millis(10230));
}
#[tokio::test(start_paused = true)]
async fn cspark_complete_rpc_error_is_not_retried() {
    let start=tokio::time::Instant::now();let mut calls=0;
    let result=cspark_complete_with_backoff(&tokio::runtime::Handle::current(),|| {
        calls+=1;async {Err(HdfsError::DataTransferError("original RPC error".into()))}
    }).await;
    assert!(matches!(result,Err(HdfsError::DataTransferError(_))));
    assert_eq!(calls,1);assert_eq!(start.elapsed(),Duration::ZERO);
}
