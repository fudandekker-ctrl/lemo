// Keep the pinned upstream's cumulative backoff allowance and RPC error policy.
// Only shorten the early polls. Native calls are never dropped on cancellation:
// the owning actor must finish closing before it can report that IO is drained.
pub(crate) async fn cspark_complete_with_backoff<F, Fut>(
    handle: &tokio::runtime::Handle,
    mut complete: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let mut remaining = Duration::from_millis(
        COMPLETE_RETRY_DELAY_MS * ((1u64 << COMPLETE_RETRIES) - 1),
    );
    let mut interval = Duration::from_millis(10);
    loop {
        if complete().await? {
            return Ok(());
        }
        let delay = interval.min(remaining);
        let sleep = {
            let _guard = handle.enter();
            tokio::time::sleep(delay)
        };
        sleep.await;
        remaining -= delay;
        if remaining.is_zero() {
            return Err(HdfsError::OperationFailed(
                "Failed to complete file in time".to_string(),
            ));
        }
        interval = interval.saturating_mul(2);
    }
}
