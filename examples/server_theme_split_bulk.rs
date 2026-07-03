use job_rs::{
    AnySender, AsyncScope, SenderExt, StaticThreadPool, just, starts_on, sync_wait, when_all,
};

#[derive(Clone)]
struct HttpRequest {
    url: String,
    body: String,
}

struct HttpResponse {
    status_code: u16,
    body: String,
}

#[derive(Clone)]
struct Image {
    data: String,
}

fn extract_image(request: HttpRequest) -> Image {
    Image { data: request.body }
}

fn extract_images(request: HttpRequest) -> Vec<Image> {
    request
        .body
        .lines()
        .map(|line| Image {
            data: line.to_owned(),
        })
        .collect()
}

fn apply_canny(image: Image) -> Image {
    Image {
        data: format!("canny / {}", image.data),
    }
}

fn apply_sobel(image: Image) -> Image {
    Image {
        data: format!("sobel / {}", image.data),
    }
}

fn apply_prewitt(image: Image) -> Image {
    Image {
        data: format!("prewitt / {}", image.data),
    }
}

fn apply_blur(image: Image) -> Image {
    Image {
        data: format!("blur / {}", image.data),
    }
}

fn imgvec_to_response(images: Vec<Image>) -> HttpResponse {
    HttpResponse {
        status_code: 200,
        body: images
            .into_iter()
            .map(|image| image.data)
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

fn handle_edge_detection_request(
    request: HttpRequest,
) -> AnySender<HttpResponse, std::convert::Infallible> {
    println!("handling {}", request.url);
    let image = just(request).then(extract_image).split();
    when_all((
        image.clone().then(apply_canny),
        image.clone().then(apply_sobel),
        image.then(apply_prewitt),
    ))
    .then(|(canny, sobel, prewitt)| HttpResponse {
        status_code: 200,
        body: format!("{}, {}, {}", canny.data, sobel.data, prewitt.data),
    })
    .boxed()
}

fn handle_multi_blur_request(
    request: HttpRequest,
) -> AnySender<HttpResponse, std::convert::Infallible> {
    println!("handling {}", request.url);
    just(request)
        .then(extract_images)
        .let_value(|images| {
            let image_count = images.len();
            just(images).bulk(image_count, |index, images| {
                images[index] = apply_blur(images[index].clone());
            })
        })
        .then(imgvec_to_response)
        .boxed()
}

fn main() {
    let pool = StaticThreadPool::new(8);
    let scope = AsyncScope::new();
    let scheduler = pool.scheduler();

    for _ in 0..3 {
        let request = HttpRequest {
            url: "/edge_detect".to_owned(),
            body: "scene".to_owned(),
        };
        let action = handle_edge_detection_request(request).then(|response| {
            println!(
                "Sending response: {} / {}",
                response.status_code, response.body
            );
        });
        scope.spawn(starts_on(scheduler.clone(), action));
    }

    for _ in 0..3 {
        let request = HttpRequest {
            url: "/multi_blur".to_owned(),
            body: "img1\nimg2\nimg3\nimg4\n".to_owned(),
        };
        let action = handle_multi_blur_request(request).then(|response| {
            println!(
                "Sending response: {} / {}",
                response.status_code, response.body
            );
        });
        scope.spawn(starts_on(scheduler.clone(), action));
    }

    sync_wait(scope.on_empty()).expect("scope failed");
}
