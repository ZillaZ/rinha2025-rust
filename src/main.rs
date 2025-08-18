use chrono::{DateTime, Utc};
use crossbeam::channel::{Receiver, Sender, unbounded};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};
use postgres::{Config, NoTls};
use r2d2_postgres::{PostgresConnectionManager, r2d2};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::env::var;
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;
use ureq::Agent;
use uuid::Uuid;

#[derive(Serialize, Deserialize, Clone)]
struct PaymentInfo {
    #[serde(rename = "correlationId")]
    correlation_id: String,
    amount: f64,
}

fn query_worker(
    receiver: Receiver<(String, Token)>,
    pool: r2d2::Pool<PostgresConnectionManager<NoTls>>,
    sender: Sender<(Token, Vec<u8>)>,
) {
    const BAD_REQUEST: &[u8] = b"HTTP/1.1 400 Bad Request\r\n\r\n";
    while let Ok((request, token)) = receiver.recv() {
        let Ok(mut client) = pool.get() else {
            panic!("Connection with Postgres failed!")
        };
        let url = Url::from_raw(request);
        let from = if let Some((_, from)) = url.params.get("from") {
            let Ok(from) = DateTime::parse_from_rfc3339(&from) else {
                println!("From: {from} is not on format");
                let _ = sender.send((token, BAD_REQUEST.into()));
                continue;
            };
            from.naive_utc()
        } else {
            DateTime::UNIX_EPOCH.naive_utc()
        };
        let to = if let Some((_, to)) = url.params.get("to") {
            let Ok(to) = DateTime::parse_from_rfc3339(&to) else {
                println!("To: {to} is not on format");
                let _ = sender.send((token, BAD_REQUEST.into()));
                continue;
            };
            to.naive_utc()
        } else {
            Utc::now().naive_utc()
        };

        let default = client.query_one("select COUNT(*), SUM(amount) from Transactions where (time > ($1) and time < ($2) and db = 'default')", &[&from, &to]).unwrap();
        let fallback = client.query_one("select COUNT(*), SUM(amount) from Transactions where (time > ($1) and time < ($2) and db = 'fallback')", &[&from, &to]).unwrap();
        let (default_count, default_amount): (i64, Option<f64>) = (default.get(0), default.get(1));
        let (fallback_count, fallback_amount): (i64, Option<f64>) =
            (fallback.get(0), fallback.get(1));
        let default_amount = default_amount.unwrap_or(0.0);
        let fallback_amount = fallback_amount.unwrap_or(0.0);
        let default = PaymentDetails::new(default_count as usize, default_amount);
        let fallback = PaymentDetails::new(fallback_count as usize, fallback_amount);
        let summary = PaymentSummary::new(default, fallback);
        let bind = serde_json::json!(summary).to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            bind.len(),
            bind
        );
        let _ = sender.send((token, response.as_bytes().to_vec()));
    }
}

fn insertion_worker(
    work_receiver: Receiver<(DateTime<Utc>, Uuid, f64, String)>,
    pool: r2d2::Pool<PostgresConnectionManager<NoTls>>,
) {
    while let Ok((now, uuid, amount, db)) = work_receiver.recv() {
        let Ok(mut connection) = pool.get() else {
            eprintln!(
                "Failed to get DB connection from pool. Data for UUID {} might be lost.",
                uuid
            );
            continue;
        };
        if let Err(e) = connection.execute(
            "INSERT INTO Transactions (time, id, amount, db) VALUES ($1, $2, $3, $4)",
            &[&now.naive_utc(), &uuid, &amount, &db],
        ) {
            eprintln!("Failed to insert transaction {}: {}", uuid, e);
        }
    }
}

struct WorkerManager {
    worker_count: usize,
    insertion_worker_count: usize,
}

impl WorkerManager {
    fn new(worker_count: usize, insertion_worker_count: usize) -> Self {
        Self {
            worker_count,
            insertion_worker_count,
        }
    }

    fn start(
        &mut self,
        _endpoint_receiver: Receiver<String>,
        _agent: Arc<Agent>,
    ) -> (
        Sender<(DateTime<Utc>, Uuid, f64, String)>,
        Sender<(String, Token)>,
        Receiver<(Token, Vec<u8>)>,
    ) {
        let (payment_sender, payment_receiver) = unbounded();
        let (query_sender, query_receiver) = unbounded();
        let (result_sender, result_receiver) = unbounded();
        let connection_string = var("CONN_STRING").unwrap();
        let config: Config = connection_string.parse().unwrap();
        let manager = PostgresConnectionManager::new(config, NoTls);
        let pool = r2d2_postgres::r2d2::Pool::new(manager).unwrap();

        for _ in 0..self.insertion_worker_count {
            let payment_receiver = payment_receiver.clone();
            let pool = pool.clone();
            std::thread::spawn(move || insertion_worker(payment_receiver, pool));
        }

        for _ in 0..self.worker_count {
            let query_receiver = query_receiver.clone();
            let pool = pool.clone();
            let result_sender = result_sender.clone();
            std::thread::spawn(move || query_worker(query_receiver, pool, result_sender));
        }
        (payment_sender, query_sender, result_receiver)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct HealthStatus {
    #[serde(rename = "failing")]
    is_failing: bool,
    #[serde(rename = "minResponseTime")]
    response_time: i64,
}

fn check_endpoint_health(endpoint: &str, agent: &Arc<Agent>) -> Result<HealthStatus, ()> {
    let Ok(response) = agent.get(endpoint).set("Accept", "*/*").call() else {
        println!("EXEC FAILED");
        return Err(());
    };
    if response.status() != 200 {
        return Err(());
    }
    let Ok(health) = response.into_json::<HealthStatus>() else {
        return Err(());
    };

    Ok(health)
}

fn healthcheck(sender: Sender<String>, agent: Arc<Agent>) {
    let default = var("DEFAULT_ADDR").unwrap();
    let fallback = var("FALLBACK_ADDR").unwrap();
    let is_checker = var("checker").is_ok();

    let mut client = redis::Client::open(format!("redis://{}/", var("REDIS").unwrap()));
    for _ in 0..5 {
        if client.is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_secs(5));
        println!("Redis database opening failed. Retrying in 5 seconds...");
        client = redis::Client::open(format!("redis://{}/", var("REDIS").unwrap()));
    }
    let client = client.unwrap();

    let sleep_duration = if is_checker {
        Duration::from_secs(5)
    } else {
        Duration::from_secs(1)
    };
    loop {
        let Ok(mut connection) = client.get_connection() else {
            println!("Healthcheck failed to get Redis connection. Skipping this check.");
            std::thread::sleep(sleep_duration);
            continue;
        };
        let choice = if is_checker {
            let default_status =
                check_endpoint_health(&format!("{default}/payments/service-health"), &agent);
            let fallback_status =
                check_endpoint_health(&format!("{fallback}/payments/service-health"), &agent);
            println!("RESULTS: {:?} | {:?}", default_status, fallback_status);
            let best_choice = match (default_status, fallback_status) {
                (Ok(d), Ok(f)) => {
                    if d.is_failing && f.is_failing {
                        "queue".into()
                    } else if d.is_failing {
                        fallback.clone()
                    } else if f.is_failing {
                        default.clone()
                    } else if f.response_time < d.response_time {
                        fallback.clone()
                    } else {
                        default.clone()
                    }
                }
                (Ok(d), Err(_)) => {
                    if d.is_failing {
                        "queue".into()
                    } else {
                        default.clone()
                    }
                }
                (Err(_), Ok(f)) => {
                    if f.is_failing {
                        "queue".into()
                    } else {
                        fallback.clone()
                    }
                }
                (Err(_), Err(_)) => "queue".into(),
            };

            let _ = redis::cmd("SET")
                .arg("best")
                .arg(&best_choice)
                .exec(&mut connection);
            best_choice
        } else {
            redis::cmd("GET")
                .arg("best")
                .query(&mut connection)
                .unwrap_or_else(|_| "queue".to_string())
        };

        sender.send(choice).unwrap();
        std::thread::sleep(sleep_duration);
    }
}

struct HttpServer {
    listener: TcpListener,
}

impl HttpServer {
    fn new(addr: &str) -> Self {
        let listener = TcpListener::bind(addr.parse().unwrap()).unwrap();
        Self { listener }
    }

    fn listen(mut self, endpoint_receiver: Receiver<String>, agent: Arc<Agent>) {
        use std::net::ToSocketAddrs;
        println!("STARTED LISTEN");
        let worker_count = var("WORKERS")
            .expect("No WORKERS env variable")
            .parse::<usize>()
            .unwrap();
        let insertion_worker_count = var("INSERTION_WORKERS")
            .expect("No INSERTION_WORKERS env variable")
            .parse::<usize>()
            .unwrap();
        let mut manager = WorkerManager::new(worker_count, insertion_worker_count);
        let (payment_sender, query_sender, result_receiver) =
            manager.start(endpoint_receiver.clone(), agent);

        let mut poll = Poll::new().unwrap();
        let mut events = Events::with_capacity(2056);
        poll.registry()
            .register(&mut self.listener, Token(0), Interest::READABLE)
            .unwrap();

        let mut connections = HashMap::<Token, Connection>::new();
        let mut acc = 0;

        let default = var("DEFAULT_ADDR")
            .unwrap()
            .trim_start_matches("http://")
            .to_string();
        let fallback = var("FALLBACK_ADDR")
            .unwrap()
            .trim_start_matches("http://")
            .to_string();
        let default_addr = match default.to_socket_addrs().and_then(|mut iter| {
            iter.next().ok_or(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "Hostname lookup failed",
            ))
        }) {
            Ok(addr) => addr,
            Err(e) => {
                eprintln!("Error: {e}");
                return;
            }
        };

        let fallback_addr = match fallback.to_socket_addrs().and_then(|mut iter| {
            iter.next().ok_or(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "Hostname lookup failed",
            ))
        }) {
            Ok(addr) => addr,
            Err(e) => {
                eprintln!("Error: {e}");
                return;
            }
        };
        let mut endpoint = Some(default_addr.clone());
        let mut queue: VecDeque<(PaymentInfo, DateTime<Utc>)> = VecDeque::new();

        loop {
            while let Ok((token, result)) = result_receiver.try_recv() {
                if let Some(connection) = connections.get_mut(&token) {
                    connection.write_buffer = result;
                    connection.state = ConnectionState::HttpAnswSending;
                    connection.offset = 0;

                    poll.registry()
                        .reregister(&mut connection.stream, token, Interest::WRITABLE)
                        .unwrap();
                }
            }
            poll.poll(&mut events, Some(Duration::from_millis(1)))
                .unwrap();
            if let Ok(new_endpoint) = endpoint_receiver.try_recv() {
                endpoint = match (new_endpoint.contains("default"), new_endpoint == "queue") {
                    (_, true) => None,
                    (true, false) => Some(default_addr.clone()),
                    (false, false) => Some(fallback_addr.clone()),
                };
            };

            /*
             *
            if let Some(endpoint) = endpoint {
                while let Some((payment_info, now)) = queue.pop_front() {
                    acc += 1;
                    let token = Token(acc);

                    let Ok(mut stream) = TcpStream::connect(endpoint) else {
                        queue.push_back((payment_info, now));
                        continue;
                    };
                    stream.set_nodelay(true).unwrap();
                    let db_name = if endpoint == default_addr {
                        "default"
                    } else {
                        "fallback"
                    }
                    .to_string();
                    let date_fmt = &now.to_rfc3339()[..23];
                    let json_str = format!(
                        r#"{{"correlationId":"{}","amount":{},"requestedAt":"{}Z"}}"#,
                        payment_info.correlation_id, payment_info.amount, date_fmt
                    );
                    let request = format!(
                        "POST /payments HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        endpoint,
                        json_str.len(),
                        json_str
                    );

                    poll.registry()
                        .register(&mut stream, token, Interest::WRITABLE)
                        .unwrap();
                    let connection = Connection {
                        stream,
                        state: ConnectionState::HttpReqSending,
                        offset: 0,
                        read_buffer: vec![0; 1024],
                        write_buffer: request.into_bytes(),
                        pending_payment: Some((payment_info, now)),
                        db_name,
                    };
                    connections.insert(token, connection);
                }
            }
             */

            for event in events.iter() {
                match event.token() {
                    Token(0) => {
                        let (mut stream, _) = self.listener.accept().unwrap();
                        stream.set_nodelay(true).unwrap();
                        acc += 1;
                        let token = Token(acc);
                        poll.registry()
                            .register(&mut stream, token, Interest::READABLE)
                            .unwrap();
                        connections.insert(token, Connection::new(stream));
                    }
                    token => {
                        let mut should_close = false;
                        if let Some(connection) = connections.get_mut(&token) {
                            match connection.state {
                                ConnectionState::HttpReqReceiving => {
                                    if !event.is_readable() {
                                        continue;
                                    }
                                    poll.registry()
                                        .reregister(
                                            &mut connection.stream,
                                            token,
                                            Interest::WRITABLE,
                                        )
                                        .unwrap();

                                    let mut request_complete = false;
                                    loop {
                                        match connection
                                            .stream
                                            .read(&mut connection.read_buffer[connection.offset..])
                                        {
                                            Ok(0) => {
                                                should_close = true;
                                                break;
                                            }
                                            Ok(n) => {
                                                connection.offset += n;
                                                if connection.read_buffer[..connection.offset]
                                                    .windows(4)
                                                    .any(|w| w == b"\r\n\r\n")
                                                {
                                                    request_complete = true;
                                                    break;
                                                }
                                            }
                                            Err(ref e)
                                                if e.kind() == std::io::ErrorKind::WouldBlock =>
                                            {
                                                break;
                                            }
                                            Err(_) => {
                                                should_close = true;
                                                break;
                                            }
                                        }
                                    }

                                    if request_complete {
                                        let mut headers = [httparse::EMPTY_HEADER; 16];
                                        let mut request = httparse::Request::new(&mut headers);
                                        connection.state = ConnectionState::HttpAnswSending;
                                        poll.registry()
                                            .reregister(
                                                &mut connection.stream,
                                                token,
                                                Interest::WRITABLE,
                                            )
                                            .unwrap();

                                        if let Ok(httparse::Status::Complete(body_start)) = request
                                            .parse(&connection.read_buffer[..connection.offset])
                                        {
                                            match (request.method, request.path) {
                                                (Some("POST"), Some("/payments")) => {
                                                    connection.write_buffer = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec();

                                                    let body = connection.read_buffer
                                                        [body_start..connection.offset]
                                                        .to_vec();

                                                    if let Ok(payment_info) =
                                                        serde_json::from_slice::<PaymentInfo>(&body)
                                                    {
                                                        let now = Utc::now();
                                                        if endpoint.is_none() {
                                                            queue.push_back((payment_info, now));
                                                        } else {
                                                            let endpoint = endpoint.unwrap();
                                                            acc += 1;
                                                            let new_token = Token(acc);
                                                            let Ok(mut stream) =
                                                                TcpStream::connect(endpoint)
                                                            else {
                                                                queue
                                                                    .push_back((payment_info, now));
                                                                continue;
                                                            };
                                                            stream.set_nodelay(true).unwrap();
                                                            let db_name =
                                                                if endpoint == default_addr {
                                                                    "default"
                                                                } else {
                                                                    "fallback"
                                                                }
                                                                .to_string();
                                                            let date_fmt = &now.to_rfc3339()[..23];
                                                            let json_str = format!(
                                                                r#"{{"correlationId":"{}","amount":{},"requestedAt":"{}Z"}}"#,
                                                                payment_info.correlation_id,
                                                                payment_info.amount,
                                                                date_fmt
                                                            );
                                                            let http_req = format!(
                                                                "POST /payments HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                                                                endpoint,
                                                                json_str.len(),
                                                                json_str
                                                            );

                                                            poll.registry()
                                                                .register(
                                                                    &mut stream,
                                                                    new_token,
                                                                    Interest::WRITABLE,
                                                                )
                                                                .unwrap();
                                                            let new_conn = Connection {
                                                                stream,
                                                                state:
                                                                    ConnectionState::HttpReqSending,
                                                                offset: 0,
                                                                read_buffer: vec![0; 1024],
                                                                write_buffer: http_req.into_bytes(),
                                                                pending_payment: Some((
                                                                    payment_info,
                                                                    now,
                                                                )),
                                                                db_name,
                                                            };
                                                            connections.insert(new_token, new_conn);
                                                        }
                                                    }
                                                }
                                                (Some("GET"), Some(path))
                                                    if path.starts_with("/payments-summary") =>
                                                {
                                                    let query_part =
                                                        request.path.unwrap_or("").to_string();
                                                    let _ = query_sender.send((query_part, token));
                                                    connection.state =
                                                        ConnectionState::WaitingSqlQuery;
                                                }
                                                _ => {
                                                    connection.write_buffer =
                                                        b"HTTP/1.1 404 Not Found\r\n\r\n".to_vec();
                                                }
                                            }
                                        }
                                    }
                                }
                                ConnectionState::WaitingSqlQuery => continue,
                                ConnectionState::HttpReqSending => {
                                    if event.is_writable() {
                                        poll.registry()
                                            .reregister(
                                                &mut connection.stream,
                                                token,
                                                Interest::READABLE,
                                            )
                                            .unwrap();
                                        connection.offset = 0;
                                        loop {
                                            match connection.stream.write(
                                                &connection.write_buffer[connection.offset..],
                                            ) {
                                                Ok(0) => {
                                                    should_close = true;
                                                    break;
                                                }
                                                Ok(n) => {
                                                    connection.offset += n;
                                                    if connection.offset
                                                        >= connection.write_buffer.len() - 1
                                                    {
                                                        connection.state =
                                                            ConnectionState::HttpAnswReceiving;
                                                        connection.offset = 0;
                                                        break;
                                                    }
                                                }
                                                Err(ref e)
                                                    if e.kind()
                                                        == std::io::ErrorKind::WouldBlock =>
                                                {
                                                    break;
                                                }
                                                Err(_) => {
                                                    should_close = true;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                                ConnectionState::HttpAnswReceiving => {
                                    if !event.is_readable() {
                                        continue;
                                    }
                                    poll.registry()
                                        .reregister(
                                            &mut connection.stream,
                                            token,
                                            Interest::WRITABLE,
                                        )
                                        .unwrap();
                                    let mut response_complete = false;
                                    loop {
                                        match connection
                                            .stream
                                            .read(&mut connection.read_buffer[connection.offset..])
                                        {
                                            Ok(0) => {
                                                should_close = true;
                                                break;
                                            }
                                            Ok(n) => {
                                                connection.offset += n;

                                                if connection.offset == connection.read_buffer.len() {
                                                    connection.read_buffer.resize(connection.read_buffer.len() + 1024, 0);
                                                }

                                                if connection.read_buffer[..connection.offset]
                                                    .windows(4)
                                                    .any(|w| w == b"\r\n\r\n")
                                                {
                                                    response_complete = true;
                                                    break;
                                                }
                                            }
                                            Err(ref e)
                                                if e.kind() == std::io::ErrorKind::WouldBlock =>
                                            {
                                                break;
                                            }
                                            Err(_) => {
                                                should_close = true;
                                                break;
                                            }
                                        }
                                    }

                                    if response_complete {
                                        let mut headers = [httparse::EMPTY_HEADER; 16];
                                        let mut response = httparse::Response::new(&mut headers);
                                        if let Ok(httparse::Status::Complete(_)) = response
                                            .parse(&connection.read_buffer[..connection.offset])
                                        {
                                            match response.code {
                                                Some(200..=299) => {
                                                    if let Some((payment_info, now)) =
                                                        connection.pending_payment.take()
                                                    {
                                                        if let Ok(uuid) = Uuid::parse_str(
                                                            &payment_info.correlation_id,
                                                        ) {
                                                            let _ = payment_sender.send((
                                                                now,
                                                                uuid,
                                                                payment_info.amount,
                                                                connection.db_name.clone(),
                                                            ));
                                                        }
                                                    }
                                                }
                                                Some(500) => {
                                                    if let Some(work) =
                                                        connection.pending_payment.take()
                                                    {
                                                        queue.push_back(work);
                                                    }
                                                }
                                                _ => ()
                                            }
                                        }
                                    }
                                }
                                ConnectionState::HttpAnswSending => {
                                    if event.is_writable() {
                                        connection.offset = 0;
                                        loop {
                                            match connection.stream.write(
                                                &connection.write_buffer[connection.offset..],
                                            ) {
                                                Ok(0) => {
                                                    should_close = true;
                                                    break;
                                                }
                                                Ok(n) => {
                                                    connection.offset += n;
                                                    if connection.offset
                                                        >= connection.write_buffer.len() - 1
                                                    {
                                                        poll.registry()
                                                            .reregister(
                                                                &mut connection.stream,
                                                                token,
                                                                Interest::READABLE,
                                                            )
                                                            .unwrap();
                                                        connection.state =
                                                            ConnectionState::HttpReqReceiving;
                                                        connection.offset = 0;
                                                        break;
                                                    }
                                                }
                                                Err(ref e)
                                                    if e.kind()
                                                        == std::io::ErrorKind::WouldBlock =>
                                                {
                                                    break;
                                                }
                                                Err(_) => {
                                                    should_close = true;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        if should_close {
                            let mut conn = connections.remove(&token).unwrap();
                            poll.registry().deregister(&mut conn.stream).unwrap();
                        }
                    }
                }
            }
        }
    }
}

#[derive(Debug, PartialEq)]
enum ConnectionState {
    HttpReqSending,
    HttpReqReceiving,
    HttpAnswReceiving,
    HttpAnswSending,
    WaitingSqlQuery,
}

struct Connection {
    stream: TcpStream,
    state: ConnectionState,
    offset: usize,
    read_buffer: Vec<u8>,
    write_buffer: Vec<u8>,
    pending_payment: Option<(PaymentInfo, DateTime<Utc>)>,
    db_name: String,
}

impl Connection {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            state: ConnectionState::HttpReqReceiving,
            offset: 0,
            read_buffer: vec![0; 1024],
            write_buffer: vec![],
            pending_payment: None,
            db_name: String::new(),
        }
    }
}

#[derive(Default)]
struct UrlParams {
    params: Vec<(String, String)>,
}

impl From<&str> for UrlParams {
    fn from(value: &str) -> Self {
        fn parse_param(pair: &str) -> (String, String) {
            let mut parts = pair.splitn(2, '=');
            let key = parts.next().unwrap_or("").to_string();
            let value = parts.next().unwrap_or("").to_string();
            (key, value)
        }
        let params_str = value.split('&').collect::<Vec<&str>>();
        UrlParams {
            params: params_str.into_iter().map(parse_param).collect(),
        }
    }
}

impl UrlParams {
    fn get(&self, target: &str) -> Option<(String, String)> {
        self.params.iter().find(|(key, _)| key == target).cloned()
    }
}

struct Url {
    _path: String,
    params: UrlParams,
}

impl Url {
    fn from_raw(url: String) -> Self {
        let mut params = UrlParams::default();
        let path_part = url.split('?').collect::<Vec<&str>>();
        let _path = path_part[0].to_string();
        if path_part.len() > 1 {
            params = UrlParams::from(path_part[1]);
        }
        Self { _path, params }
    }
}

fn main() {
    let addr = var("ADDR").expect("No ADDR env variable");
    let server = HttpServer::new(&addr);
    let (endpoint_sender, endpoint_receiver) = unbounded();
    let agent = Arc::new(ureq::agent());
    let clone = agent.clone();
    std::thread::spawn(move || healthcheck(endpoint_sender, clone));
    server.listen(endpoint_receiver, agent);
}

#[derive(Serialize, Deserialize)]
struct PaymentDetails {
    #[serde(rename = "totalRequests")]
    total_requests: usize,
    #[serde(rename = "totalAmount")]
    total_amount: f64,
}

impl PaymentDetails {
    fn new(total_requests: usize, total_amount: f64) -> Self {
        Self {
            total_requests,
            total_amount,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct PaymentSummary {
    default: PaymentDetails,
    fallback: PaymentDetails,
}

impl PaymentSummary {
    fn new(default: PaymentDetails, fallback: PaymentDetails) -> Self {
        Self { default, fallback }
    }
}
