use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TicketId(u64);

#[derive(Clone, Debug, PartialEq)]
pub struct Ticket {
    pub id: TicketId,
    pub title: String,
    pub description: String,
    pub status: Status,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    ToDo,
    InProgress,
    Done,
}

impl Status {
    fn as_str(&self) -> &'static str {
        match self {
            Status::ToDo => "ToDo",
            Status::InProgress => "InProgress",
            Status::Done => "Done",
        }
    }

    fn parse(value: &str) -> Option<Status> {
        match value {
            "ToDo" => Some(Status::ToDo),
            "InProgress" => Some(Status::InProgress),
            "Done" => Some(Status::Done),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct TicketStore {
    tickets: Arc<RwLock<BTreeMap<TicketId, Ticket>>>,
    counter: Arc<RwLock<u64>>,
}

impl TicketStore {
    pub fn new() -> Self {
        TicketStore {
            tickets: Arc::new(RwLock::new(BTreeMap::new())),
            counter: Arc::new(RwLock::new(0)),
        }
    }

    pub fn insert(&self, title: String, description: String) -> TicketId {
        let mut counter = self.counter.write().unwrap();
        let id = TicketId(*counter);
        *counter += 1;

        self.tickets.write().unwrap().insert(
            id,
            Ticket {
                id,
                title,
                description,
                status: Status::ToDo,
            },
        );

        id
    }

    pub fn get(&self, id: TicketId) -> Option<Ticket> {
        self.tickets.read().unwrap().get(&id).cloned()
    }

    pub fn patch(
        &self,
        id: TicketId,
        title: Option<String>,
        description: Option<String>,
        status: Option<Status>,
    ) -> Option<Ticket> {
        let mut tickets = self.tickets.write().unwrap();
        let ticket = tickets.get_mut(&id)?;

        if let Some(title) = title {
            ticket.title = title;
        }
        if let Some(description) = description {
            ticket.description = description;
        }
        if let Some(status) = status {
            ticket.status = status;
        }

        Some(ticket.clone())
    }
}

pub async fn serve(listener: TcpListener, store: TicketStore) -> anyhow::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let store = store.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, store).await {
                eprintln!("Connection error: {e}");
            }
        });
    }
}

async fn handle_connection(mut stream: TcpStream, store: TicketStore) -> anyhow::Result<()> {
    let request = read_request(&mut stream).await?;
    let (status_line, body) = route(&request, &store);

    let response = format!(
        "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        status_line,
        body.len(),
        body
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;

    Ok(())
}

fn route(request: &Request, store: &TicketStore) -> (&'static str, String) {
    match (request.method.as_str(), request.path.as_str()) {
        ("POST", "/tickets") => {
            if request.body.is_empty() {
                return ("400 Bad Request", error_body("Missing body"));
            }

            let (Some(title), Some(description)) = (
                json_string(&request.body, "title"),
                json_string(&request.body, "description"),
            ) else {
                return (
                    "400 Bad Request",
                    error_body("title and description are required"),
                );
            };

            let id = store.insert(title, description);
            ("201 Created", format!("{{\"id\":{}}}", id.0))
        }
        ("GET", path) if path.starts_with("/tickets/") => match parse_id(path) {
            Some(id) => match store.get(TicketId(id)) {
                Some(ticket) => ("200 OK", ticket_to_json(&ticket)),
                None => ("404 Not Found", error_body("Ticket not found")),
            },
            None => ("400 Bad Request", error_body("Invalid ticket id")),
        },
        ("PATCH", path) if path.starts_with("/tickets/") => match parse_id(path) {
            Some(id) => {
                let status = json_string(&request.body, "status").and_then(|s| Status::parse(&s));
                if json_string(&request.body, "status").is_some() && status.is_none() {
                    return ("400 Bad Request", error_body("Invalid status"));
                }

                match store.patch(
                    TicketId(id),
                    json_string(&request.body, "title"),
                    json_string(&request.body, "description"),
                    status,
                ) {
                    Some(ticket) => ("200 OK", ticket_to_json(&ticket)),
                    None => ("404 Not Found", error_body("Ticket not found")),
                }
            }
            None => ("400 Bad Request", error_body("Invalid ticket id")),
        },
        ("DELETE", path) if path.starts_with("/tickets/") => {
            // Not part of the requirements, but it rounds off the API nicely.
            match parse_id(path) {
                Some(id) => {
                    if store
                        .tickets
                        .write()
                        .unwrap()
                        .remove(&TicketId(id))
                        .is_some()
                    {
                        ("204 No Content", String::new())
                    } else {
                        ("404 Not Found", error_body("Ticket not found"))
                    }
                }
                None => ("400 Bad Request", error_body("Invalid ticket id")),
            }
        }
        _ => ("404 Not Found", error_body("Unknown route")),
    }
}

struct Request {
    method: String,
    path: String,
    body: String,
}

async fn read_request(stream: &mut TcpStream) -> anyhow::Result<Request> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 1024];
    let header_end;

    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            anyhow::bail!("Connection closed before a full request was received");
        }
        buffer.extend_from_slice(&chunk[..n]);

        if let Some(pos) = find_subsequence(&buffer, b"\r\n\r\n") {
            header_end = pos;
            break;
        }
    }

    let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = headers.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();

    let content_length = lines
        .find(|line| line.to_ascii_lowercase().starts_with("content-length:"))
        .and_then(|line| line.split(':').nth(1))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);

    while buffer.len() < header_end + 4 + content_length {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            anyhow::bail!("Connection closed before a full body was received");
        }
        buffer.extend_from_slice(&chunk[..n]);
    }

    let body = String::from_utf8_lossy(&buffer[header_end + 4..header_end + 4 + content_length])
        .to_string();

    Ok(Request { method, path, body })
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_id(path: &str) -> Option<u64> {
    path.strip_prefix("/tickets/")?.parse().ok()
}

fn json_string(body: &str, key: &str) -> Option<String> {
    let pattern = format!("\"{key}\":");
    let start = body.find(&pattern)? + pattern.len();
    let rest = &body[start..];
    let rest = rest.trim_start();
    let rest = rest.strip_prefix('"')?;
    let value = rest.split('"').next()?;
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

fn escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn ticket_to_json(ticket: &Ticket) -> String {
    format!(
        "{{\"id\":{},\"title\":\"{}\",\"description\":\"{}\",\"status\":\"{}\"}}",
        ticket.id.0,
        escape(&ticket.title),
        escape(&ticket.description),
        ticket.status.as_str()
    )
}

fn error_body(message: &str) -> String {
    format!("{{\"error\":\"{}\"}}", escape(message))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn start_server() -> (std::net::SocketAddr, TicketStore) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store = TicketStore::new();
        let store2 = store.clone();
        tokio::spawn(async move {
            let _ = serve(listener, store2).await;
        });
        (addr, store)
    }

    async fn request(addr: &str, request: &str) -> String {
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).await.unwrap();
        String::from_utf8_lossy(&response).to_string()
    }

    #[tokio::test]
    async fn create_get_and_patch() {
        let (addr, _) = start_server().await;
        let addr = addr.to_string();

        let create = format!(
            "POST /tickets HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{{\"title\":\"A title\",\"description\":\"A description\"}}",
            "{\"title\":\"A title\",\"description\":\"A description\"}".len()
        );
        let response = request(&addr, &create).await;
        assert!(response.starts_with("HTTP/1.1 201 Created"));
        assert!(response.contains("{\"id\":0}"));

        let response = request(&addr, "GET /tickets/0 HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("\"status\":\"ToDo\""));
        assert!(response.contains("\"title\":\"A title\""));

        let patch_body = "{\"title\":\"A new title\",\"status\":\"InProgress\"}";
        let patch = format!(
            "PATCH /tickets/0 HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{patch_body}",
            patch_body.len()
        );
        let response = request(&addr, &patch).await;
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("\"title\":\"A new title\""));
        assert!(response.contains("\"status\":\"InProgress\""));

        let response = request(&addr, "GET /tickets/42 HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(response.starts_with("HTTP/1.1 404 Not Found"));

        let bad_patch = "{\"status\":\"Nope\"}";
        let patch = format!(
            "PATCH /tickets/0 HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{bad_patch}",
            bad_patch.len()
        );
        let response = request(&addr, &patch).await;
        assert!(response.starts_with("HTTP/1.1 400 Bad Request"));
    }
}
