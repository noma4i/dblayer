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
      url: "https://github.com/noma4i/dblayer/releases/download/6.63.0/DBlayer.xcframework.zip",
      checksum: "4159cff8f80e6ade445befef7d88a3f9f0e2957722998c3eb7d1ebdd287f37d5"
    ),
    .target(
      name: "DBlayerTesting",
      dependencies: ["DBlayer"],
      path: "swift/Sources/DBlayerTesting",
      swiftSettings: [.swiftLanguageMode(.v5)]
    )
  ]
)
