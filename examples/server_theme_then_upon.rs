use job_rs::{AnySender, AsyncScope, SenderExt, StaticThreadPool, just, starts_on, sync_wait};
use std::convert::Infallible;

#[derive(Clone)]
struct HttpRequest {
    url: String,
    body: String,
}

struct HttpResponse {
    status_code: u16,
    body: String,
}

enum ObjectType {
    Human,
    Dog,
    Cat,
    Bird,
    Unknown,
    GeneralError,
    Cancelled,
}

struct ClassificationResult {
    object_type: ObjectType,
    accuracy: u8,
    details: String,
}

struct Image {
    data: String,
}

fn extract_image(request: HttpRequest) -> Result<Image, String> {
    if request.body.is_empty() {
        Err(format!("no image found for {}", request.url))
    } else {
        Ok(Image { data: request.body })
    }
}

fn classify(image: Image) -> ClassificationResult {
    let object_type = match image.data.as_str() {
        "human" => ObjectType::Human,
        "cat" => ObjectType::Cat,
        "dog" => ObjectType::Dog,
        "bird" => ObjectType::Bird,
        _ => ObjectType::Unknown,
    };

    ClassificationResult {
        object_type,
        accuracy: 93,
        details: image.data,
    }
}

fn on_classification_error(error: String) -> ClassificationResult {
    ClassificationResult {
        object_type: ObjectType::GeneralError,
        accuracy: 100,
        details: error,
    }
}

fn on_classification_cancelled() -> ClassificationResult {
    ClassificationResult {
        object_type: ObjectType::Cancelled,
        accuracy: 100,
        details: String::new(),
    }
}

fn to_response(result: ClassificationResult) -> HttpResponse {
    match result.object_type {
        ObjectType::GeneralError => HttpResponse {
            status_code: 500,
            body: result.details,
        },
        ObjectType::Cancelled => HttpResponse {
            status_code: 503,
            body: "cancelled".to_owned(),
        },
        ObjectType::Human
        | ObjectType::Dog
        | ObjectType::Cat
        | ObjectType::Bird
        | ObjectType::Unknown => HttpResponse {
            status_code: 200,
            body: format!("{} ({})", result.details, result.accuracy),
        },
    }
}

fn handle_classify_request(request: HttpRequest) -> AnySender<HttpResponse, Infallible> {
    just(request)
        .map_error(|never| -> String { match never {} })
        .then_result(extract_image)
        .then(classify)
        .upon_error(on_classification_error)
        .upon_stopped(on_classification_cancelled)
        .then(to_response)
        .boxed()
}

fn main() {
    let scope = AsyncScope::new();
    let pool = StaticThreadPool::new(8);
    let scheduler = pool.scheduler();

    for index in 0..12 {
        let body = if index % 2 == 0 {
            "human"
        } else if index % 3 == 0 {
            "cat"
        } else if index % 5 == 0 {
            "dog"
        } else if index % 7 == 0 {
            "bird"
        } else {
            ""
        };

        let request = HttpRequest {
            url: "/classify".to_owned(),
            body: body.to_owned(),
        };

        let action = handle_classify_request(request).then(|response| {
            println!(
                "Sending response: {} / {}",
                response.status_code, response.body
            );
        });
        scope.spawn(starts_on(scheduler.clone(), action));
    }

    sync_wait(scope.on_empty()).expect("scope failed");
}
