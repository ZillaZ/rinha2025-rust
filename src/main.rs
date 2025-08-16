use std::collections::VecDeque;
use std::io::Read;
use std::net::{TcpStream, TcpListener};
use std::env::var;
use std::sync::mpsc::{channel, Sender, Receiver};
use std::time::Duration;
use chrono::{DateTime, Utc};
use pest::{iterators::{Pair, Pairs}, Parser};
use pest_derive::Parser;
use postgres::{Client, NoTls};

#[derive(Clone, Default, PartialEq)]
enum HttpMethod {
    #[default]
    GET,
    POST
}

impl ToString for HttpMethod {
    fn to_string(&self) -> String {
        use HttpMethod::*;
        match self {
            GET => "GET",
            POST => "POST"
        }.into()
    }
}

impl From<Pair<'_, Rule>> for HttpMethod {
    fn from(value: Pair<'_, Rule>) -> Self {
        match value.as_str() {
            "GET" => HttpMethod::GET,
            "POST" => HttpMethod::POST,
            _ => unreachable!()
        }
    }
}

struct HttpHeader {
    key: String,
    value: String
}

impl HttpHeader {
    fn new(key: &str, value: &str) -> Self {
        Self { key: key.into(), value: value.into() }
    }
}

impl ToString for HttpHeader {
    fn to_string(&self) -> String {
        format!("{}: {}", self.key, self.value)
    }
}

impl From<Pairs<'_, Rule>> for HttpHeader {
    fn from(pairs: Pairs<Rule>) -> Self {
        let mut key = String::new();
        let mut value = String::new();
        for pair in pairs {
            match pair.as_rule() {
                Rule::header_key => key = pair.as_str().trim_start_matches("\"").trim_end_matches("\"").to_string(),
                Rule::header_value => value = pair.as_str().to_string(),
                _ => unreachable!()
            }
        }
        HttpHeader { key, value }
    }
}

#[derive(Clone, Default)]
struct JsonField {
    pub key: String,
    pub value: JsonValue
}

impl ToString for JsonField {
    fn to_string(&self) -> String {
        format!("\"{}\":{}", self.key, self.value.to_string())
    }
}

impl JsonField {
    fn new(key: String, value: JsonValue) -> Self {
        Self { key, value }
    }
}

#[derive(Clone, Default)]
struct JsonObject {
    fields: Vec<JsonField>
}

impl JsonObject {
    fn get(&self, target: &str) -> JsonValue {
        for field in self.fields.iter() {
            if field.key != target { continue }
            return field.value.clone()
        }
        panic!("Object does not have key {target}")
    }
}

impl ToString for JsonObject {
    fn to_string(&self) -> String {
        let mut buffer = format!("{{");
        if self.fields.len() == 0 {
            buffer.push_str(&self.fields[0].to_string());
        }else{
            for i in 0..self.fields.len()-1 {
                let field = &self.fields[i];
                buffer.push_str(&field.to_string());
                buffer.push(',');
            }
            buffer.push_str(&self.fields[self.fields.len()-1].to_string())
        }
        buffer.push('}');
        buffer
    }
}

impl From<Pairs<'_, Rule>> for JsonObject {
    fn from(pairs: Pairs<'_, Rule>) -> Self {
        let mut field = JsonField::default();
        let mut fields = Vec::new();
        for pair in pairs {
            match pair.as_rule() {
                Rule::text => field.key = pair.as_str().trim_start_matches("\"").trim_end_matches("\"").into(),
                Rule::json_value => {
                    field.value = JsonValue::from(pair);
                    fields.push(field.clone());
                },
                _ => unreachable!()
            }
        }
        Self { fields }
    }
}

#[derive(Clone, Default)]
enum JsonValue {
    Object(JsonObject),
    List(Vec<JsonValue>),
    Bool(bool),
    Integer(i64),
    Float(f64),
    Text(String),
    #[default]
    Null
}

impl ToString for JsonValue {
    fn to_string(&self) -> String {
        use JsonValue::*;
        match self {
            Object(obj) => obj.to_string(),
            List(list) => {
                let mut buffer = format!("[");
                if list.len() == 0 {
                    buffer.push_str(&list[0].to_string());
                }else{
                    for i in 0..list.len()-1{
                        let value = &list[i];
                        buffer.push_str(&value.to_string());
                        buffer.push(',');
                    }
                    buffer.push_str(&list[list.len()-1].to_string());
                }
                buffer.push(']');
                buffer
            }
            Bool(boolean) => boolean.to_string(),
            Integer(int) => int.to_string(),
            Float(float) => float.to_string(),
            Text(text) => text.clone(),
            Null => "null".into()
        }
    }
}

impl From<Pair<'_, Rule>> for JsonValue {
    fn from(pair: Pair<'_, Rule>) -> Self {
        let eval = pair.into_inner().next().unwrap();
        match eval.as_rule() {
            Rule::text => Self::Text(eval.as_str().into()),
            Rule::integer => Self::Integer(eval.as_str().parse::<i64>().unwrap()),
            Rule::float => Self::Float(eval.as_str().parse::<f64>().unwrap()),
            Rule::bool => Self::Bool(eval.as_str() == "true"),
            Rule::null => Self::Null,
            Rule::object => Self::Object(JsonObject::from(eval.into_inner())),
            Rule::list => {
                let mut values = Vec::new();
                for pair in eval.into_inner() {
                    values.push(JsonValue::from(pair));
                }
                Self::List(values)
            },
            rule => unreachable!("{:?}", rule)
        }
    }
}

impl JsonValue {
    fn as_int(&self) -> i64 {
        let JsonValue::Integer(int) = self else {
            panic!("Called as int on non int json value")
        };
        *int
    }

    fn as_bool(&self) -> bool {
        let JsonValue::Bool(boolean) = self else {
            panic!("Called as bool on non boolean value")
        };
        *boolean
    }
}

#[derive(Default)]
struct HttpRequest {
    method: HttpMethod,
    url: String,
    _version: String,
    headers: Vec<HttpHeader>,
    payload: Option<JsonValue>
}

impl HttpRequest {
    fn from_payload(pairs: Pairs<Rule>) -> Self {
        let mut method = HttpMethod::GET;
        let mut url = "/".to_string();
        let mut _version = "0".to_string();
        let mut headers = Vec::new();
        let mut payload = None;
        for pair in pairs {
            match pair.as_rule() {
                Rule::http_method => method = HttpMethod::from(pair),
                Rule::request_path => url = pair.as_str().to_string(),
                Rule::http_version => _version = pair.as_str().to_string(),
                Rule::http_header => headers.push(HttpHeader::from(pair.into_inner())),
                Rule::json_value => payload = Some(JsonValue::from(pair)),
                rule => unreachable!("{:?}", rule)
            }
        }
        Self { method, url, _version, headers, payload }
    }

    fn exec(&self, addr: &str) -> Option<HttpResponse> {
        use std::io::Write;
        let mut buffer = format!("{} {} HTTP/1.1\n", self.method.to_string(), self.url.trim());
        for header in self.headers.iter() {
            buffer.push_str(&header.to_string());
            buffer.push('\n');
        }
        buffer.push('\n');
        let mut buffer = buffer.into_bytes();
        if let Some(ref payload) = self.payload {
            buffer.extend_from_slice(&payload.to_string().into_bytes());
        }
        let Ok(mut stream) = std::net::TcpStream::connect(addr.trim_start_matches("http://")) else {
            return None;
        };
        let Ok(_) = stream.write_all(&buffer) else {
            return None;
        };
        let Ok(response) = String::from_utf8(read(&mut stream)) else {
            return None;
        };
        if let Ok(response) = HttpResponse::try_from(response) {
            Some(response)
        }else{
            None
        }
    }
}

impl From<Pairs<'_, Rule>> for HttpRequest {
    fn from(pairs: Pairs<Rule>) -> Self {
        for pair in pairs {
            match pair.as_rule() {
                Rule::payload => return HttpRequest::from_payload(pair.into_inner()),
                Rule::EOI => continue,
                _ => unreachable!()
            }
        }
        unreachable!()
    }
}

#[derive(Parser)]
#[grammar = "http_grammar"]
struct HttpParser;

#[derive(Clone)]
struct PaymentInfo {
    correlation_id: String,
    amount: f64,
    requested_at: String
}

impl PaymentInfo {
    fn to_json(&self) -> JsonValue {
        let correlation_id_field = JsonField::new("correlationId".into(), JsonValue::Text(self.correlation_id.clone()));
        let amount_field = JsonField::new("amount".into(), JsonValue::Float(self.amount));
        let requested_at_field = JsonField::new("requestedAt".into(), JsonValue::Text(format!("\"{}\"", self.requested_at.clone())));
        JsonValue::Object(JsonObject { fields: vec![correlation_id_field, amount_field, requested_at_field] })
    }
}

impl TryFrom<JsonValue> for PaymentInfo {
    type Error = ();
    fn try_from(value: JsonValue) -> Result<PaymentInfo, Self::Error> {
        let JsonValue::Object(object) = value else {
            return Err(())
        };
        let JsonValue::Text(correlation_id) = object.get("correlationId") else {
            return Err(())
        };
        let JsonValue::Float(amount) = object.get("amount") else {
            return Err(())
        };
        Ok(PaymentInfo { correlation_id, amount, requested_at: String::new() })
    }
}

type WorkFn = fn(HttpRequest, &mut Client, Sender<PaymentInfo>)->HttpResponse;

#[derive(Clone)]
struct Work {
    method: HttpMethod,
    path: String,
    work: WorkFn,
}

impl Work {
    fn matches(&self, request: &HttpRequest) -> bool {
        let url = Url::from_raw(request.url.clone());
        return self.method == request.method && self.path == url.path
    }
}

struct HttpResponse {
    status_code: u16,
    status_msg: String,
    headers: Vec<HttpHeader>,
    body: Vec<JsonValue>
}

impl TryFrom<String> for HttpResponse {
    type Error = ();
    fn try_from(value: String) -> Result<HttpResponse, Self::Error> {
        let Ok(mut result) = HttpParser::parse(Rule::payload, &value) else {
            return Err(());
        };
        Ok(HttpResponse::from(result.next().unwrap().into_inner()))
    }
}

impl From<Pairs<'_, Rule>> for HttpResponse {
    fn from(pairs: Pairs<'_, Rule>) -> Self {
        let mut status_code = 200;
        let mut status_msg = String::new();
        let mut headers = Vec::new();
        let mut body = Vec::new();

        for pair in pairs {
            match pair.as_rule() {
                Rule::status_code => status_code = pair.as_str().parse::<u16>().unwrap(),
                Rule::status_msg => status_msg = pair.as_str().into(),
                Rule::http_header => headers.push(HttpHeader::from(pair.into_inner())),
                Rule::json_value => body.push(JsonValue::from(pair)),
                Rule::http_version => continue,
                rule => unreachable!("{:?}", rule)
            }
        }
        Self { status_code, status_msg, headers, body }
    }
}

impl HttpResponse {
    fn to_vec(&self) -> Vec<u8> {
        let mut ret = format!("HTTP/1.1 {} {}", self.status_code, self.status_msg);
        ret.push('\n');
        for header in self.headers.iter() {
            ret.push_str(&header.to_string());
            ret.push('\n');
        }
        ret.push('\n');
        let mut bytes = ret.into_bytes();
        for value in self.body.iter() {
            bytes.extend_from_slice(&value.to_string().into_bytes());
        }
        bytes
    }

    fn bad_request() -> Self {
        HttpResponse{ status_code: 400, status_msg: "Bad Request".into(), headers: vec![], body: Vec::new() }
    }

    fn not_found() -> Self {
        HttpResponse { status_code: 404, status_msg: "Not Found".into(), headers: vec![], body: Vec::new() }
    }

    fn ok() -> Self {
        HttpResponse { status_code: 200, status_msg: "OK".into(), headers: vec![], body: Vec::new() }
    }
}

fn read(stream: &mut TcpStream) -> Vec<u8> {
    use std::io::ErrorKind;
    let mut buffer = vec![0; 1024];
    let mut total_data = Vec::new();
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => {
                total_data.extend_from_slice(&buffer[..n]);
                if n < buffer.len() {
                    break;
                }
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                break;
            }
            Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => panic!("Error while reading from stream: {:?}", e),
        }
    }
    total_data
}

fn process_payment(mut payment_info: PaymentInfo, endpoint: &str, fallback: &str, connection: &mut Client) -> bool {
    let now = Utc::now();
    payment_info.requested_at = now.to_rfc3339().to_string();
    payment_info.requested_at = format!("{}Z", &payment_info.requested_at[..23]);
    let mut request = HttpRequest::default();
    request.method = HttpMethod::POST;
    request.url = "/payments".into();
    let json = payment_info.to_json();
    let json_str = json.to_string();
    request.payload = Some(json);
    request.headers.push(HttpHeader::new("Host", endpoint.trim_start_matches("http://")));
    request.headers.push(HttpHeader::new("User-Agent", "rusthttp"));
    request.headers.push(HttpHeader::new("Accept", "*/*"));
    request.headers.push(HttpHeader::new("Content-Type", "application/json"));
    request.headers.push(HttpHeader::new("Content-Length", &json_str.len().to_string()));
    println!("endpoint is {endpoint}");
    if let Some(response) = request.exec(endpoint) {
        let db = if endpoint.contains("default") {
            "default"
        }else{
            "fallback"
        };
        let Ok(uuid) = uuid::Uuid::parse_str(&payment_info.correlation_id.trim_start_matches("\"").trim_end_matches("\"")) else {
            return true;
        };
        if response.status_code == 200 {
            let n = pg_bigdecimal::BigDecimal::parse_bytes(payment_info.amount.to_string().as_bytes(), 10);
            connection.execute("insert into Transactions values (($1), ($2), ($3), ($4))", &[&now.naive_utc(), &uuid, &pg_bigdecimal::PgNumeric { n }, &db]).unwrap();
        }
        response.status_code == 200
    }else if let Some(response) = request.exec(fallback) {
        let db = if fallback.contains("default") {
            "default"
        }else{
            "fallback"
        };
        let Ok(uuid) = uuid::Uuid::parse_str(&payment_info.correlation_id.trim_start_matches("\"").trim_end_matches("\"")) else {
            return true;
        };
        if response.status_code == 200 {
            let n = pg_bigdecimal::BigDecimal::parse_bytes(payment_info.amount.to_string().as_bytes(), 10);
            connection.execute("insert into Transactions values (($1), ($2), ($3), ($4))", &[&now.naive_utc(), &uuid, &pg_bigdecimal::PgNumeric { n }, &db]).unwrap();
        }
        response.status_code == 200
    }else{
        true
    }
}

struct InsertionWork {
    sender: Sender<PaymentInfo>,
    endpoint_sender: Sender<String>
}

impl InsertionWork {
    fn new() -> (InsertionWork, Receiver<PaymentInfo>, Receiver<String>) {
        let (sender, pay_receiver) = channel();
        let (endpoint_sender, receiver) = channel();
        (InsertionWork { sender, endpoint_sender }, pay_receiver, receiver)
    }
}

fn insertion_worker(work_receiver: Receiver<PaymentInfo>, endpoint_receiver: Receiver<String>) {
    let default = var("DEFAULT_ADDR").unwrap();
    let fallback = var("FALLBACK_ADDR").unwrap();
    let mut endpoint = "queue".into();
    let mut other = fallback.clone();
    let mut queue = Vec::<PaymentInfo>::new();
    let conn_string = var("CONN_STRING").unwrap();
    let mut connection = Client::connect(&conn_string, NoTls);
    for _ in 0..5 {
        if connection.is_ok() { break }
        println!("Postgres database connection is not ready. Retrying in 5 seconds...");
        std::thread::sleep(Duration::from_secs(5));
        connection = Client::connect(&conn_string, NoTls);
    }
    let Ok(mut connection) = connection else {
        panic!("Connection with Postgres failed!")
    };
    println!("Connected to postgres");
    loop {
        if let Ok(new_endpoint) = endpoint_receiver.try_recv() {
            other = if new_endpoint == default {
                fallback.clone()
            }else{
                default.clone()
            };
            endpoint = new_endpoint;
        }
        if endpoint.as_str() != "queue" {
            queue = queue
                .into_iter()
                .filter(|x| !process_payment(x.clone(), &endpoint, &other, &mut connection))
                .collect();
        }

        while let Ok(work) = work_receiver.try_recv() {
            if endpoint.as_str() == "queue" {
                queue.push(work);
            }else{
                if !process_payment(work.clone(), &endpoint, &other, &mut connection) {
                    queue.push(work);
                }
            }
        }
    }
}

fn worker(stream_receiver: Receiver<TcpStream>, works: Vec<Work>, mut connection: Client, payment_sender: Sender<PaymentInfo>) {
    use std::io::Write;
    loop {
        if let Ok(mut stream) = stream_receiver.try_recv() {
            let request = read(&mut stream);
            let request = String::from_utf8(request).unwrap();
            if let Ok(request_pairs) = HttpParser::parse(Rule::payload, &request) {
                let request = HttpRequest::from(request_pairs);
                let mut work = None;
                for w in works.iter() {
                    if !w.matches(&request) {continue;}
                    work = Some(w);
                    break;
                }
                if let Some(work) = work {
                    let work = work.work;
                    let response = work(request, &mut connection, payment_sender.clone());
                    stream.write_all(&response.to_vec()).unwrap();
                }else{
                    stream.write_all(&HttpResponse::not_found().to_vec()).unwrap();
                }
            }else{
                println!("bad request");
                stream.write_all(&HttpResponse::bad_request().to_vec()).unwrap();
            }
            let _ = stream.flush();
        }
    }
}

struct Communication {
    sender: Sender<TcpStream>,
}

impl Communication {
    fn new() -> (Self, Receiver<TcpStream>) {
        let (sender, stream_receiver) = channel();
        (Self { sender }, stream_receiver)
    }
}

struct WorkerManager {
    receiver: Receiver<TcpStream>,
    senders: VecDeque<Communication>,
    works: Vec<Work>,
    worker_count: usize,
    conn_string: String,
    insertion_worker_count: usize,
    insertion_workers: VecDeque<InsertionWork>,
    payment_sender: Sender<PaymentInfo>,
    payment_receiver: Receiver<PaymentInfo>
}

impl WorkerManager {
    fn new(receiver: Receiver<TcpStream>, worker_count: usize, insertion_worker_count: usize, conn_string: String, payment_sender: Sender<PaymentInfo>, payment_receiver: Receiver<PaymentInfo>) -> Self {
        let senders = VecDeque::with_capacity(worker_count);
        let insertion_workers = VecDeque::with_capacity(worker_count);
        Self { receiver, senders, works: Vec::new(), worker_count, conn_string, insertion_worker_count, payment_sender, payment_receiver, insertion_workers }
    }

    fn register(&mut self, method: HttpMethod, path: &str, work: WorkFn) {
        self.works.push(Work { method, path: path.into(), work })
    }

    fn start(&mut self, endpoint_receiver: Receiver<String>) {
        for _ in 0..self.insertion_worker_count {
            let (worker, receiver, endpoint_receiver) = InsertionWork::new();
            self.insertion_workers.push_back(worker);
            std::thread::spawn(move || insertion_worker(receiver, endpoint_receiver));
        }
        for _ in 0..self.worker_count {
            let (communication, receiver) = Communication::new();
            let works = self.works.clone();
            let mut connection = Client::connect(&self.conn_string, NoTls);
            for _ in 0..5 {
                if connection.is_ok() { break }
                println!("Postgres database connection is not ready. Retrying in 5 seconds...");
                std::thread::sleep(Duration::from_secs(5));
                connection = Client::connect(&self.conn_string, NoTls);
            }
            let Ok(connection) = connection else {
                panic!("Connection with Postgres failed!")
            };
            println!("Connected to postgres");
            let payment_sender = self.payment_sender.clone();
            std::thread::spawn(move || {
                worker(receiver, works, connection, payment_sender)
            });
            self.senders.push_back(communication)
        }
        loop {
            if let Ok(endpoint) = endpoint_receiver.try_recv() {
                for worker in self.insertion_workers.iter() {
                    worker.endpoint_sender.send(endpoint.clone()).unwrap();
                }
            }
            while let Ok(info) = self.payment_receiver.try_recv() {
                let worker = self.insertion_workers.pop_front().unwrap();
                worker.sender.send(info).unwrap();
                self.insertion_workers.push_back(worker);
            }
            if let Ok(stream) = self.receiver.try_recv() {
                let communication = self.senders.pop_front().unwrap();
                communication.sender.send(stream).unwrap();
                self.senders.push_back(communication);
            }
        }
    }
}

fn healthcheck(sender: Sender<String>) {
    let default = var("DEFAULT_ADDR").unwrap();
    let fallback = var("FALLBACK_ADDR").unwrap();
    let mut choice = default.clone();
    let is_checker = var("checker").is_ok();
    let mut client = redis::Client::open(format!("redis://{}/", var("REDIS").unwrap()));
    for _ in 0..5 {
        if client.is_ok() { break }
        std::thread::sleep(Duration::from_secs(5));
        println!("Redis database opening failed. Retrying in 5 seconds...");
        client = redis::Client::open(format!("redis://{}/", var("REDIS").unwrap()));
    }
    let client = client.unwrap();
    let mut connection = client.get_connection();
    for _ in 0..5 {
        if connection.is_ok() { break }
        std::thread::sleep(Duration::from_secs(5));
        println!("Redis connection is not ready. Retrying in 5 seconds...");
        connection = client.get_connection();
    }
    let mut connection = connection.unwrap();
    println!("Connected to redis!");
    redis::cmd("SET").arg("best").arg(&default).exec(&mut connection).unwrap();
    let mut request = HttpRequest::default();
    request.url = "/payments/service-health".into();
    request.headers.push(HttpHeader::new("Host", "0.0.0.0"));
    request.headers.push(HttpHeader::new("User-Agent", "rusthttp"));
    request.headers.push(HttpHeader::new("Accept", "*/*"));

    loop {
        if !is_checker {
            let result : String = redis::cmd("GET").arg("best").query(&mut connection).unwrap();
            choice = result.clone();
        }else{
            let mut failing = false;
            _ = failing;
            let mut time = 5000;
            if let Some(default_response) = request.exec(&default) {
                if default_response.status_code == 200 {
                    if default_response.body.is_empty() {
                        panic!()
                    }
                    let JsonValue::Object(ref payload) = default_response.body[1] else {
                        panic!()
                    };
                    failing = payload.get("failing").as_bool();
                    time = payload.get("minResponseTime").as_int();
                    choice = default.clone();
                }else{
                    failing = true;
                }
            }else{
                println!("default healthcheck failed");
                choice = fallback.clone();
                failing = true;
            }
            if let Some(fallback_response) = request.exec(&fallback) {
                if fallback_response.status_code == 200 {
                    if fallback_response.body.is_empty() {
                        panic!()
                    }
                    let JsonValue::Object(ref payload) = fallback_response.body[1] else {
                        panic!()
                    };
                    let fallback_failing = payload.get("failing").as_bool();
                    if failing && fallback_failing {
                        choice = "queue".into();
                        println!("IS FAILING TOO");
                    }else if failing && !fallback_failing {
                        choice = fallback.clone();
                    }else if payload.get("minResponseTime").as_int() < time {
                        choice = fallback.clone();
                    }
                }else if failing {
                    println!("Not OK");
                    choice = "queue".into();
                }
            }else if failing {
                println!("Req failed");
                choice = "queue".into();
            }
            redis::cmd("SET").arg("best").arg(&choice).exec(&mut connection).unwrap();
        }
        sender.send(choice.to_string()).unwrap();
        std::thread::sleep(Duration::from_secs(5));
    }
}

struct HttpServer {
    listener: TcpListener,
    sender: Sender<TcpStream>
}

impl HttpServer {
    fn new(addr: &str, sender: Sender<TcpStream>) -> Self {
        let listener = TcpListener::bind(addr).unwrap();
        Self { listener, sender }
    }

    fn listen(&self) {
        println!("Listening...");
        for stream in self.listener.incoming() {
            let stream = stream.unwrap();
            self.sender.send(stream).unwrap();
        }
    }
}

#[derive(Default)]
struct UrlParams {
    params: Vec<(String, String)>
}

impl From<&str> for UrlParams {
    fn from(value: &str) -> Self {
        fn parse_param(pair: &str) -> (String, String) {
            let slice = pair.split("=").collect::<Vec<&str>>();
            (slice[0].into(), slice[1..].concat())
        }
        let slice = value;
        let params_str = slice.split("&").collect::<Vec<&str>>();
        UrlParams { params: params_str.into_iter().map(|x| parse_param(x)).collect() }
    }
}

impl UrlParams {
    fn get(&self, target: &str) -> Option<(String, String)> {
        self.params.iter().find(|(key,_)| key == target).cloned()
    }
}

struct Url {
    path: String,
    params: UrlParams
}

impl Url {
    fn from_raw(url: String) -> Self {
        let mut params = UrlParams::default();
        let path = if let Some(param_start) = url.find("?") {
            params = UrlParams::from(&url[param_start+1..]);
            url[..param_start].into()
        }else{
            url
        };
        Self { path, params }
    }
}

fn main() {
    let addr = var("ADDR").expect("No ADDR env variable");
    let worker_count = var("WORKERS").expect("No WORKERS env variable").parse::<usize>().unwrap();
    let conn_string = var("CONN_STRING").expect("No CONN_STRING env variable");
    let insertion_worker_count = var("INSERTION_WORKERS").expect("No INSERTION_WORKERS env variable").parse::<usize>().unwrap();
    let (sender, receiver) = channel();
    let server = HttpServer::new(&addr, sender);
    let (payment_sender, payment_receiver) = channel();
    let mut manager = WorkerManager::new(receiver, worker_count, insertion_worker_count, conn_string, payment_sender, payment_receiver);
    manager.register(HttpMethod::POST, "/payments", payments);
    manager.register(HttpMethod::GET, "/payments-summary", payments_summary);
    manager.register(HttpMethod::POST, "/purge-payments", purge_payments);
    let (endpoint_sender, endpoint_receiver) = channel();
    std::thread::spawn(move || healthcheck(endpoint_sender));
    std::thread::spawn(move || manager.start(endpoint_receiver));
    server.listen();
}

struct PaymentDetails {
    total_requests: usize,
    total_amount: f64
}

impl PaymentDetails {
    fn new(total_requests: usize, total_amount: f64) -> Self {
        Self { total_requests, total_amount }
    }

    fn to_json(&self) -> JsonObject {
        let req_field = JsonField::new("totalRequests".into(), JsonValue::Integer(self.total_requests as i64));
        let amount_field = JsonField::new("totalAmount".into(), JsonValue::Float(self.total_amount));
        JsonObject { fields: vec![req_field, amount_field] }
    }
}
struct PaymentSummary {
    default: PaymentDetails,
    fallback: PaymentDetails
}

impl PaymentSummary {
    fn new(default: PaymentDetails, fallback: PaymentDetails) -> Self {
        Self { default, fallback }
    }

    fn to_json(&self) -> JsonObject {
        let default = JsonField::new("default".into(), JsonValue::Object(self.default.to_json()));
        let fallback = JsonField::new("fallback".into(), JsonValue::Object(self.fallback.to_json()));
        JsonObject { fields: vec![default, fallback] }
    }
}

fn payments_summary(request: HttpRequest, client: &mut Client, _payment_sender: Sender<PaymentInfo>) -> HttpResponse {
    let url = Url::from_raw(request.url);
    let from = if let Some((_, from)) = url.params.get("from") {
        let Ok(from) = DateTime::parse_from_rfc3339(&from) else {
            println!("From: {from} is not on format");
            return HttpResponse::bad_request()
        };
        from.naive_utc()
    }else{
        DateTime::UNIX_EPOCH.naive_utc()
    };
    let to = if let Some((_, to)) = url.params.get("to") {
        let Ok(to) = DateTime::parse_from_rfc3339(&to) else {
            println!("To: {to} is not on format");
            return HttpResponse::bad_request()
        };
        to.naive_utc()
    }else{
        Utc::now().naive_utc()
    };

    let default = client.query_one("select COUNT(*), SUM(amount) from Transactions where (time > ($1) and time < ($2) and db = 'default')", &[&from, &to]).unwrap();
    let fallback = client.query_one("select COUNT(*), SUM(amount) from Transactions where (time > ($1) and time < ($2) and db = 'fallback')", &[&from, &to]).unwrap();
    let (default_count, default_amount) : (i64, Option<pg_bigdecimal::PgNumeric>) = (default.get(0), default.get(1));
    let (fallback_count, fallback_amount) : (i64, Option<pg_bigdecimal::PgNumeric>) = (fallback.get(0), fallback.get(1));
    let default_amount = if let Some(default_amount) = default_amount {
        default_amount.n.unwrap().to_string().parse::<f64>().unwrap()
    }else{
        0.0
    };
    let fallback_amount = if let Some(fallback_amount) = fallback_amount {
        fallback_amount.n.unwrap().to_string().parse::<f64>().unwrap()
    }else{
        0.0
    };
    let default = PaymentDetails::new(default_count as usize, default_amount);
    let fallback = PaymentDetails::new(fallback_count as usize, fallback_amount);
    let summary = PaymentSummary::new(default, fallback);
    let mut response = HttpResponse::ok();
    response.body = vec![JsonValue::Object(summary.to_json())];
    response
}

fn payments(request: HttpRequest, _connection: &mut Client, payment_sender: Sender<PaymentInfo>) -> HttpResponse {
    let Some(payload) = request.payload else {
        println!("no body");
        return HttpResponse::bad_request();
    };
    let Ok(payment_info) = PaymentInfo::try_from(payload.clone()) else {
        return HttpResponse::not_found();
    };
    payment_sender.send(payment_info).unwrap();
    HttpResponse::ok()
}

fn purge_payments(_request: HttpRequest, client: &mut Client, _: Sender<PaymentInfo>) -> HttpResponse {
    client.execute("delete from Transactions", &[]).unwrap();
    HttpResponse::ok()
}
