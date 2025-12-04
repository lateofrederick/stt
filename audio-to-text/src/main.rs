use rumqttc::{AsyncClient, MqttOptions, Packet, QoS};
use std::{env, time::Duration, str::from_utf8};
use tokio::{time, fs::File, io::AsyncReadExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut mqtt_options= MqttOptions::new("audio-client-id", "test.mosquitto.org", 1883);
    mqtt_options.set_max_packet_size(10 * 1024 * 1024, 10 * 1024 * 1024);
    mqtt_options.set_keep_alive(Duration::from_secs(5));

    let (client, mut eventloop) = AsyncClient::new(mqtt_options, 10);
    client.subscribe("audio/done", QoS::AtLeastOnce).await?;
    println!("Subscribed to 'audio/done'");
    { 
        let args: Vec<String> = env::args().collect();

        if args.len() < 2 {
            eprintln!("Usage: cargo run -- <path_to_mp3_file>");
            std::process::exit(1);
        }
    
        let file_path = &args[1];

        let mut file = File::open(file_path).await?;
        let mut mp3_payload = Vec::new();
        file.read_to_end(&mut mp3_payload).await?;


        println!("Publishing file...");
        client.publish("audio/send", QoS::AtLeastOnce, false, mp3_payload).await?;
        println!("File sent! Now waiting for responses");
    }

    loop {
        match eventloop.poll().await {
            // Incoming Packet
            Ok(rumqttc::Event::Incoming(Packet::Publish(msg))) => {
                println!("Received message: {}", msg.topic);

                if let Ok(text) = from_utf8(&msg.payload)  {
                    println!("Content (Text): {}", text);
                } else {
                    println!("Content (Binary): {} bytes", msg.payload.len());
                }
            },
            // Other Incoming Events
            Ok(rumqttc::Event::Incoming(packet)) => {
                println!("Incoming packet: {:?}", packet);
            }
            // Outgoing Events
           Ok(rumqttc::Event::Outgoing(_)) => {}
            Err(e) => {
                eprintln!("Connection Error: {:?}. Retrying...", e);
                // prevent tight loops on error
                time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
