use job_rs::{
    AnySender, AsyncScope, SenderExt, StaticThreadPool, just, just_error_as, starts_on, sync_wait,
};

#[derive(Clone)]
struct HttpRequest {
    url: String,
    body: String,
}

#[derive(Clone)]
struct HttpResponse {
    status_code: u16,
    body: String,
}

fn as_string_error<T>(
    sender: impl job_rs::Sender<Output = T, Error = std::convert::Infallible> + Send + 'static,
) -> AnySender<T, String>
where
    T: Send + 'static,
{
    sender
        .map_error(|never| -> String { match never {} })
        .boxed()
}

fn schedule_request_start(
    scheduler: StaticThreadPool,
    index: usize,
) -> AnySender<HttpRequest, String> {
    let url = if index == 7 {
        String::new()
    } else {
        format!("/query?image_idx={index}")
    };

    println!("HTTP request {index} arrived");
    as_string_error(starts_on(
        scheduler,
        just(HttpRequest {
            url,
            body: String::new(),
        }),
    ))
}

fn validate_request(request: HttpRequest) -> AnySender<HttpRequest, String> {
    println!("validating request {}", request.url);
    if request.url.is_empty() {
        just_error_as::<HttpRequest, _>("No URL".to_owned()).boxed()
    } else {
        as_string_error(just(request))
    }
}

fn handle_request(request: HttpRequest) -> AnySender<HttpResponse, String> {
    println!("handling request {}", request.url);
    as_string_error(just(HttpResponse {
        status_code: 200,
        body: format!("image details: {}", request.body),
    }))
}

fn error_to_response(error: String) -> AnySender<HttpResponse, String> {
    as_string_error(just(HttpResponse {
        status_code: 404,
        body: error,
    }))
}

fn stopped_to_response() -> AnySender<HttpResponse, String> {
    as_string_error(just(HttpResponse {
        status_code: 503,
        body: "Service temporarily unavailable".to_owned(),
    }))
}

fn send_response(response: HttpResponse) -> AnySender<(), String> {
    println!(
        "Sending back response: {} / {}",
        response.status_code, response.body
    );
    as_string_error(just(()))
}

fn main() {
    let pool = StaticThreadPool::new(8);
    let scope = AsyncScope::new();

    for index in 0..10 {
        let flow = schedule_request_start(pool.scheduler(), index)
            .let_value(validate_request)
            .let_value(handle_request)
            .let_error(error_to_response)
            .let_stopped(stopped_to_response)
            .let_value(send_response);

        scope.spawn(flow);
    }

    sync_wait(scope.on_empty()).expect("scope failed");
}
