fn main() {
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("bantou-duck {}", bantou_duck::server::VERSION);
        return;
    }
    bantou_duck::server::run(std::io::stdin().lock(), std::io::stdout());
}
