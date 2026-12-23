// swift-tools-version: 6.0

import PackageDescription

let package = Package(
  name: "DBlayer",
  platforms: [.iOS(.v17), .tvOS("26.0"), .macOS(.v14)],
  products: [
    .library(name: "DBlayer", targets: ["DBlayer"]),
    .library(name: "DBlayerTesting", targets: ["DBlayerTesting"])
  ],
  targets: [
    .binaryTarget(
      name: "DBlayer",
      url: "https://github.com/noma4i/dblayer/releases/download/6.62.0/DBlayer.xcframework.zip",
      checksum: "7048ba420f1d2b5cc0a9a96049c080e8695e391082ffc8c3c4b4795691d56510"
    ),
    .target(
      name: "DBlayerTesting",
      dependencies: ["DBlayer"],
      path: "swift/Sources/DBlayerTesting",
      swiftSettings: [.swiftLanguageMode(.v5)]
    )
  ]
)
