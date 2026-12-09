// swift-tools-version:5.9
import PackageDescription

let package = Package(
    name: "Example",
    platforms: [.macOS(.v12)],
    dependencies: [.package(path: "../../sdk/swift")],
    targets: [.executableTarget(name: "Example", dependencies: [.product(name: "Cairn", package: "swift")])]
)
