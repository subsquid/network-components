use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::{error, info, debug};

use router_controller::controller::Controller;

use crate::dataset::Dataset;
use crate::metrics::{DATASET_HEIGHT, DATASET_SYNC_ERRORS};

async fn update_datasets(controller: &Arc<Controller>, datasets: &Vec<Dataset>) -> bool {
    let mut tasks = Vec::with_capacity(datasets.len());

    for dataset in datasets.clone() {
        let controller = controller.clone();
        tasks.push(tokio::spawn(async move {
            let height = controller.get_height(dataset.name())
                .expect("dataset must be supported");
            let next_block = height
                .and_then(|height| u32::try_from(height).ok().map(|height| height + 1))
                .unwrap_or(dataset.start_block().unwrap_or(0));

            debug!("getting new chunks for {}", dataset.url());
            let mut attempt = 0;
            let timeout = if height.is_none() {
                // it may take up to 30 minutes for initial sync
                Duration::from_secs(30 * 60)
            } else {
                Duration::from_secs(5 * 60 + attempt * 60)
            };
            let chunks = loop {
                let future = dataset.storage().get_chunks(next_block);
                match tokio::time::timeout(timeout, future).await {
                    Ok(Ok(chunks)) => {
                        info!("found new chunks in {}: {:?}", dataset.url(), chunks);
                        if let Some(chunk) = chunks.last() {
                            DATASET_HEIGHT
                                .with_label_values(&[&dataset.url()])
                                .set(chunk.last_block().into())
                        }
                        break chunks
                    },
                    Ok(Err(err)) => {
                        if attempt == 5 {
                            error!("failed to download new chunks for {}: {:?}", dataset.url(), err);
                            DATASET_SYNC_ERRORS.with_label_values(&[dataset.url()]).inc();
                            return false
                        }
                        attempt += 1;
                        info!("{}/5 retry to download {}", attempt, dataset.url());
                    },
                    Err(_) => {
                        if attempt == 5 {
                            error!("failed to download new chunks for {} within {:?}", dataset.url(), timeout);
                            DATASET_SYNC_ERRORS.with_label_values(&[dataset.url()]).inc();
                            return false
                        }
                        attempt += 1;
                        info!("{}/5 retry to download {}", attempt, dataset.url());
                    }
                }
            };

            if let Err(err) = controller.update_dataset(dataset.url(), chunks) {
                error!("failed to update dataset {}: {:?}", dataset.url(), err);
                DATASET_SYNC_ERRORS.with_label_values(&[dataset.url()]).inc();
                return false
            }
            true
        }));
    }

    let mut all_ok = true;
    for task in tasks {
        let ok = task.await.unwrap();
        all_ok = all_ok && ok;
    }
    all_ok
}

pub fn start(
    controller: Arc<Controller>,
    datasets: Vec<Dataset>,
    interval: Duration,
) {
    tokio::spawn(async move {
        let schedule_time = Instant::now() + Duration::from_secs(90);

        let bootstrap_deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if controller.all_workers_pinged() || Instant::now() >= bootstrap_deadline {
                break;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        controller.init_state_from_workers();

        loop {
            info!("trying to update datasets before scheduling");
            if update_datasets(&controller, &datasets).await {
                break;
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }

        let now = Instant::now();
        if let Some(duration) = schedule_time.checked_duration_since(now) {
            debug!("waiting {} seconds before scheduling", duration.as_secs());
            tokio::time::sleep(duration).await;
        }
        controller.schedule();

        info!("started scheduling task with {:?} interval", interval);
        loop {
            tokio::time::sleep(interval).await;
            info!("started scheduling");
            update_datasets(&controller, &datasets).await;
            controller.schedule();
            info!("finished scheduling");
        }
    });
}
