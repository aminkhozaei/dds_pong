use tokio::time::{sleep, Duration};
use dust_dds::{
    domain::domain_participant_factory::DomainParticipantFactory,
    listener::NO_LISTENER,
    dds_async::data_reader::DataReaderAsync,
    subscription::{data_reader_listener::DataReaderListener},
    infrastructure::{qos::QosKind, status::{NO_STATUS, StatusKind},sample_info::{ANY_INSTANCE_STATE, ANY_SAMPLE_STATE, ANY_VIEW_STATE}, type_support::DdsType},
};

#[derive(Debug, DdsType)]
struct HelloWorldType {
    #[dust_dds(key)]
    id: u8,
    msg: String,
}

struct MyReaderListener;

impl DataReaderListener<HelloWorldType> for MyReaderListener {
    async fn on_data_available(&mut self, the_reader: DataReaderAsync<HelloWorldType>) {
        // This code runs AUTOMATICALLY when data arrives
        if let Ok(samples) = the_reader.take(1, ANY_SAMPLE_STATE, ANY_VIEW_STATE, ANY_INSTANCE_STATE).await {
            for sample in samples {
                if let Some(data) = sample.data {
                    println!("Callback received: {} (ID: {})", data.msg, data.id);
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Setup DDS
    let domain_id = 0;
    let participant_factory = DomainParticipantFactory::get_instance();

    let participant = participant_factory
        .create_participant(domain_id, QosKind::Default, NO_LISTENER, NO_STATUS)?;

    let topic = participant
        .create_topic::<HelloWorldType>("HelloWorldTopic", "HelloWorld", QosKind::Default, NO_LISTENER, NO_STATUS)?;

    let subscriber = participant
        .create_subscriber(QosKind::Default, NO_LISTENER, NO_STATUS)?;

    let _reader = subscriber.create_datareader::<HelloWorldType>(
            &topic,
            QosKind::Default,
            Some(MyReaderListener),
            &[StatusKind::DataAvailable],
        )?;
    // Shared state or external triggers
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    let ctrl_c = tokio::signal::ctrl_c();

    // Pinning the signal future so it can be used in a loop
    tokio::pin!(ctrl_c);

    println!("Looping without a queue. Press Ctrl+C to exit.");

    loop {
        tokio::select! {
            // Event 1: A periodic timer
            _ = interval.tick() => {
                println!("Tick! 2 seconds have passed.");
            }

            // Event 2: An external signal (OS Interrupt)
            _ = &mut ctrl_c => {
                println!("\nShutdown signal received!");
                break;
            }

            // Event 3: A random async task
            _ = sleep(Duration::from_secs(5)) => {
                println!("This will never run because the interval is faster!");
            }
        }
    }

    println!("Clean exit.");
    Ok(())
}
