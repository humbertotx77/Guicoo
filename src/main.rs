use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::accept_async;
use futures_util::{StreamExt, SinkExt};
use std::sync::Arc;
use tokio::sync::Mutex;
use std::collections::HashSet;
use chrono::Local; // Para obtener la hora del servidor

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
    let (tx, _rx) = broadcast::channel(10);
    let clients = Arc::new(Mutex::new(HashSet::new()));

    println!("Servidor de chat en Rust iniciado en ws://127.0.0.1:8080");

    while let Ok((stream, _)) = listener.accept().await {
        let tx = tx.clone();
        let rx = tx.subscribe();
        let clients = clients.clone();
        tokio::spawn(handle_connection(stream, tx, rx, clients));
    }
}

async fn handle_connection(stream: TcpStream, tx: broadcast::Sender<String>, mut rx: broadcast::Receiver<String>, clients: Arc<Mutex<HashSet<String>>>) {
    let ws_stream = accept_async(stream).await.unwrap();
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    let username = format!("user_{}", rand::random::<u16>());
    clients.lock().await.insert(username.clone());
    println!("{} se ha conectado", username);

    let mut rx_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if ws_sender.send(tokio_tungstenite::tungstenite::Message::Text(msg.clone())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = ws_receiver.next().await {
        if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
            // Obtener la hora actual en formato legible
            let time = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
            let message = format!("[{}] {}: {}", time, username, text);

            // Enviar mensaje a los clientes
            let _ = tx.send(message.clone());

            // Mostrar mensaje en el servidor
            println!("Mensaje recibido: {}", message);
        }
    }

    clients.lock().await.remove(&username);
    println!("{} se ha desconectado", username);
    rx_task.abort();
}
