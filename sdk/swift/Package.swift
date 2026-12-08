// swift-tools-version:5.9
import PackageDescription

let package = Package(
    name: "Cairn",
    platforms: [.macOS(.v12), .iOS(.v15)],
    products: [.library(name: "Cairn", targets: ["Cairn"])],
    targets: [
        .target(name: "Cairn"),
        .testTarget(name: "CairnTests", dependencies: ["Cairn"]),
    ]
)
