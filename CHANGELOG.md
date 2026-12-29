# Changelog

## [0.3.0](https://github.com/aofei/wirehop/compare/v0.2.1...v0.3.0) (2026-12-29)


### ⚠ BREAKING CHANGES

* Older V1 clients can reject a server's `CANCEL` as a protocol violation. Upgrade both ends together. WebSocket clients must send unique, well-formed subprotocol offers and, if present, a single `Origin` matching the request host and explicit port.
* `RTT_CALIBRATION` kind numbers have changed under V1. Upgrade clients and servers together. Log consumers should read numeric IDs from `error_code` and `disposition_id`, and names from `error_name` and `disposition`.
* The server hello, `ERROR`, and `CLOSE_SESSION` wire formats have changed. The protocol still identifies itself as V1. Upgrade clients and servers together.
* WebSocket admission and frame IDs have changed. The protocol still identifies itself as V1. Upgrade clients and servers together.
* V1 capacity probes now occupy 4096 bytes instead of 4101. Upgrade the client and server together.
* The V1 Data frame layout has changed. Upgrade the client and server together even though the version remains V1.
* The client hello, WebSocket admission headers, and `ClockSync` payload have changed while the protocol remains V1. Upgrade both peers together and preserve `Authorization` through reverse proxies.
* V1 frame envelopes and Measurement Reply payloads use a new encoding. Update both endpoints together. The protocol version remains 1.
* V1 Ping carries only its ID, and Pong omits the echoed send timestamp. Deploy matching clients and servers together. The protocol version remains V1.
* V1 Measurement Begin no longer carries a target list. All phases bind to the carrying lane generation, and Measurement content is limited to 45 bytes. Deploy matching clients and servers together. The protocol version remains V1.
* WebSocket creation requires WireHop-HMAC instead of Bearer, and join tags use the new canonical encoding. Deploy matching clients and servers together. The protocol version remains V1.
* V1 assigns new frame IDs and adds Measurement. Deploy matching clients and servers together. The protocol version remains V1.
* V1 frame and handshake encodings have changed. Deploy matching clients and servers together. The protocol version remains V1.
* Reserve zero-ID Data with a zero deadline for exactly 4096 padding bytes. Deploy matching client and server builds together. Protocol version remains 1.
* Replace the v1 admission and relay wire layouts, remove Probe frames, and use numeric lane and path group selectors. Deploy matching client and server builds together. Protocol version remains 1.
* Redefine the v1 frame format with canonical unsigned LEB128 fields and remove Probe IDs and diagnostic length fields. Deploy matching client and server builds together. Protocol version remains 1.

### Features

* coordinate RTT calibration with dedicated measurement frames ([bf0ec33](https://github.com/aofei/wirehop/commit/bf0ec33a753f2705502509e7c8f6d451db9707cb))
* let servers cancel V1 RTT calibration before readiness ([b6b57b2](https://github.com/aofei/wirehop/commit/b6b57b207fb2f4e828ac4c32f6acd83b6569befa))
* scope V1 RTT calibration invitations and cancellation by ID ([56dd7b2](https://github.com/aofei/wirehop/commit/56dd7b23b73e86fe1d7f19554c32459f4e01bfe2))
* unify HMAC admission across all carriers ([f8a11e1](https://github.com/aofei/wirehop/commit/f8a11e17e896088344392db82338332c418374d2))


### Bug Fixes

* account for delayed feedback during relay recovery ([66a902e](https://github.com/aofei/wirehop/commit/66a902e7c92927c2556ca0154edbb9b09891fb9f))
* bound startup probes and avoid rediscovery on idle paths ([7c08fcb](https://github.com/aofei/wirehop/commit/7c08fcbc06f1a6cfcbf87df091a97fbaab7d8b06))
* control persistent ingress queue delay ([b963a14](https://github.com/aofei/wirehop/commit/b963a14c949e9d87ff5b07f34f0e004c9341f3da))
* drain accepted ingress before timing calibration ([b83263e](https://github.com/aofei/wirehop/commit/b83263effddb1524295f2d38556485f71e61c9a8))
* harden session bootstrap and handshake failure handling ([478f41f](https://github.com/aofei/wirehop/commit/478f41fc36c5e28a5050409b0b437854b484a015))
* honor UDP cancellation and validate SOCKS credentials ([a4e1373](https://github.com/aofei/wirehop/commit/a4e137313702d4452794adfd86fa52606a6d05a3))
* improve recovery on slow and changing networks ([1833888](https://github.com/aofei/wirehop/commit/18338884db11b44e25a45295a25650213a5bea44))
* measure kernel recovery from receiver delivery ([654dca1](https://github.com/aofei/wirehop/commit/654dca1d5d31fec505a4d1434fb3a202a128ce56))
* preserve delivery sampling provenance and compact relay state ([4e2f59f](https://github.com/aofei/wirehop/commit/4e2f59fb0e24acd2cc5287f94091c7853005cafb))
* preserve relay capacity and handle stalled lane shutdown ([3685eee](https://github.com/aofei/wirehop/commit/3685eee1360644161df06216749af463739f73a4))
* preserve relay feedback and batch receive accounting ([b8d619c](https://github.com/aofei/wirehop/commit/b8d619c65e0c8bdc52bf48e622c71bedac3a1d34))
* preserve UDP target affinity and prevent overlapping path probes ([6d118ae](https://github.com/aofei/wirehop/commit/6d118ae5a0a28e6eac9bf4cbcc3cf2472c361eed))
* recover stalled relay paths and reduce receive overhead ([8115564](https://github.com/aofei/wirehop/commit/8115564297bdf9693a7136c15d5a8b2669191fce))
* **relay:** adapt path discovery and measurement pauses ([bbcc196](https://github.com/aofei/wirehop/commit/bbcc1967656d7dc8575f03e22c23782e77d4a419))
* release expired relay payloads and avoid event allocations ([141d2b2](https://github.com/aofei/wirehop/commit/141d2b2f5bd631a6a4f5518db08ec1c088287924))
* retain ingress bursts within the existing byte budget ([744db39](https://github.com/aofei/wirehop/commit/744db39a36f64e1c263391d00a35e0b5d0d1354f))
* rotate probe budgets and move traffic past stalled probes ([2602c7c](https://github.com/aofei/wirehop/commit/2602c7cc264008129812531cab2aaea57008f77a))
* stabilize capacity recovery integration tests ([cab5661](https://github.com/aofei/wirehop/commit/cab56616e6119361550e381500e5f17f1f44d03c))
* stabilize carrier RTT measurement and abort tests ([0a9ac20](https://github.com/aofei/wirehop/commit/0a9ac20bd62111dee236db45c4a2675cc4fb41d3))
* stabilize multipath throughput with bounded capacity discovery ([9764416](https://github.com/aofei/wirehop/commit/97644163fed83afa3c9061f3e11e56520fddebca))


### Performance Improvements

* align V1 capacity probes and streamline relay feedback ([1af8158](https://github.com/aofei/wirehop/commit/1af81587095472bfcac6f759fc90022e8955aaff))
* avoid redundant receiver deadline checks ([16ffcd8](https://github.com/aofei/wirehop/commit/16ffcd802fa5b957b44f4cf31100d43ba1483666))
* batch ingress retention reservations ([c798978](https://github.com/aofei/wirehop/commit/c7989782d307b3dd202502063b67bfd500fec181))
* batch scheduler ingress work ([2ef6695](https://github.com/aofei/wirehop/commit/2ef66954d816b385392e9e6665814410fdca23d0))
* bound ordinary transport queue admission ([c2fb609](https://github.com/aofei/wirehop/commit/c2fb6096f4011d3df7661d0bbff80db9a5a3c3ee))
* compact V1 data frames and reduce relay overhead ([77aa276](https://github.com/aofei/wirehop/commit/77aa276e85d5786cffb1c860ad1de11628d38750))
* decouple Linux receive staging from Go CPU limits ([15aef19](https://github.com/aofei/wirehop/commit/15aef19d8c7db6a16f37c8b152f5276a46881847))
* improve TLS data batch coalescing ([3fbd954](https://github.com/aofei/wirehop/commit/3fbd9546e32fc0579b00baccf830d23ecbe2b867))
* limit unsent admission on Linux carrier sockets ([9a435bc](https://github.com/aofei/wirehop/commit/9a435bc856a023136730f7c57ac34a5d16d72686))
* reduce relay metadata copies and wake measurement drains ([015fae0](https://github.com/aofei/wirehop/commit/015fae0da99b8639b7767087b00c6ee0ef607421))
* reuse transport lane membership ([1473cf2](https://github.com/aofei/wirehop/commit/1473cf27b1997bff5929586b035d4896319ce4bf))
* simplify V1 admission and reduce relay batch overhead ([222aba7](https://github.com/aofei/wirehop/commit/222aba739bd6626e1bf4702e58c00082075c70cc))
* simplify V1 framing and measurement replies ([cb09b38](https://github.com/aofei/wirehop/commit/cb09b381c522797ead23195e7bba93fbae1dfc72))
* streamline frame encoding and delivery window updates ([538981f](https://github.com/aofei/wirehop/commit/538981ff5179473c61a30a7e16a7fce127631aef))
* streamline v1 delivery and harden carrier teardown ([c637e4c](https://github.com/aofei/wirehop/commit/c637e4c175c558c9acbffc1a5e28156389bd292d))


### Code Refactoring

* clarify protocol fields and definition order ([e75d9c3](https://github.com/aofei/wirehop/commit/e75d9c3babf8680fe24d325620028eaa40e14ad6))
* compact v1 framing and coalesce queued controls ([80e9d23](https://github.com/aofei/wirehop/commit/80e9d2325d02649ffb6fc97c3ed8f2012bbb0928))
* compact v1 framing and handshake encoding ([4bf361d](https://github.com/aofei/wirehop/commit/4bf361db9706c6a11789e097df9061edfabe231f))
* reduce relay feedback and deduplication allocations ([c62c761](https://github.com/aofei/wirehop/commit/c62c76126d147a73c3524de5dcf424bafbf21c65))
* reduce relay queue scans and maintenance work ([49b25a9](https://github.com/aofei/wirehop/commit/49b25a94a12a7495ffcea6bb7bc1e7a351d888dd))
* separate V1 admission from in-session frames ([7d919ae](https://github.com/aofei/wirehop/commit/7d919aefeaf3f01c2acb0e21547dec1bf048d223))
* simplify relay scheduling and connection setup ([8db9c84](https://github.com/aofei/wirehop/commit/8db9c8440549b784def87b48af5c7f6672ea0ed8))
* simplify v1 admission and delivery feedback ([d2e334d](https://github.com/aofei/wirehop/commit/d2e334dc901d9c64d3f364a07441ba1e8bc60476))
* simplify v1 measurement and transport hot paths ([ac6c3a9](https://github.com/aofei/wirehop/commit/ac6c3a9925bc43486ca7be65057db12d22e63700))
* simplify v1 timing and buffered WebSocket reads ([6030b65](https://github.com/aofei/wirehop/commit/6030b651c6c4854b9e2e37a340a52b3fc24b5185))
* unify V1 hello layouts and error handling ([cca44f9](https://github.com/aofei/wirehop/commit/cca44f9b6604ceeb44e0b9978ce2d7ed2101942b))


### Styles

* align Go declarations, struct literals, and test fixtures ([0286a97](https://github.com/aofei/wirehop/commit/0286a975f2aa354ca77b5440e21815bbd8b76f76))


### Tests

* correct routed capacity and retain all failure evidence ([5930f43](https://github.com/aofei/wirehop/commit/5930f4353c5915f440883610c52796ca7a21533f))
* keep client relays alive through server result collection ([8395b58](https://github.com/aofei/wirehop/commit/8395b583426363070a65fd240da39a8e0588f25f))
* use the correct recovery window in capacity change tests ([b3a45aa](https://github.com/aofei/wirehop/commit/b3a45aab1add746fd506640e9bba02ceabda6a8a))


### Continuous Integration

* include all supported commit types in changelogs ([72d3338](https://github.com/aofei/wirehop/commit/72d33388ac70e9374758bacb2bfa9e460dca9002))

## [0.2.1](https://github.com/aofei/wirehop/compare/v0.2.0...v0.2.1) (2026-09-10)


### Bug Fixes

* correct multipath scheduling estimates and Linux clock reads ([7ab2779](https://github.com/aofei/wirehop/commit/7ab2779e5cf3eb74cf2b516f3998070b007e1ffa))
* keep packet retention on the protocol clock ([d7af038](https://github.com/aofei/wirehop/commit/d7af038e9812aebd76eaf786b276d6a6167f16d7))
* preserve forwarding stability through delays and rekeys ([2872013](https://github.com/aofei/wirehop/commit/28720137561842b25dd4bb1bb11c1ceccee9a2d7))
* preserve proxy CONNECT rejection classification ([9f9cbac](https://github.com/aofei/wirehop/commit/9f9cbacfdcbc7c5a9b1176562084b3f00f502112))
* preserve sessions through transient network failures ([3635021](https://github.com/aofei/wirehop/commit/36350214f8792ce898540a935a661637f47c7de6))
* reject empty lane URL fragments and clarify relay behavior ([f55d1c1](https://github.com/aofei/wirehop/commit/f55d1c10858c1b89dea62d702b9197bcb1e5fd90))

## [0.2.0](https://github.com/aofei/wirehop/compare/v0.1.0...v0.2.0) (2026-09-09)


### Features

* add batched forwarding and resilient network recovery ([e1de96f](https://github.com/aofei/wirehop/commit/e1de96f3b308ae1a703688ff43882cc0b9e9d17d))
* add direct WireGuard UDP forwarding ([7ad5ad4](https://github.com/aofei/wirehop/commit/7ad5ad42c7f07d81b6531b5adc1ba96cde42eb14))


### Bug Fixes

* correct UDP recovery and streamline acknowledgment cleanup ([ca4dae2](https://github.com/aofei/wirehop/commit/ca4dae20b8d71988bc3c41d8c8b0d31fef79f134))
* limit the UDP GSO workaround to affected Linux releases ([c165c2c](https://github.com/aofei/wirehop/commit/c165c2c146bd21fafd5eec72e2c57a8711378e15))


### Tests

* wait for the confirmed session before reconnecting a lane ([bb56f02](https://github.com/aofei/wirehop/commit/bb56f02dd2abd4ca76e59e5d5400c23ee7e6ca88))


### Miscellaneous Chores

* bump Go to 1.27 ([fd0e6d8](https://github.com/aofei/wirehop/commit/fd0e6d88e2a90df7b42cccc10ec6ac4d59f2ac6a))
* release 0.2.0 ([c259fbe](https://github.com/aofei/wirehop/commit/c259fbe5dae63dffcc3014e64c6f66acb9540acd))

## 0.1.0 (2026-08-16)


### Features

* implement multipath WireGuard relay ([38424e1](https://github.com/aofei/wirehop/commit/38424e17f05870d210cb9caf7032dd10165930e0))


### Bug Fixes

* **laneurl:** stabilize unbracketed IPv6 diagnostics ([6ff6c41](https://github.com/aofei/wirehop/commit/6ff6c4188cb72c9867ccc4ad74dab47952c8f9dc))


### Tests

* **server:** stabilize raw rejection timing ([893a9b5](https://github.com/aofei/wirehop/commit/893a9b542a76ce662207bb4277227c9099e74cb8))


### Miscellaneous Chores

* add LICENSE ([efe43f7](https://github.com/aofei/wirehop/commit/efe43f77a4f9fb413a3a09bbd2d86fa52fa0ddeb))
* release 0.1.0 ([9e6e505](https://github.com/aofei/wirehop/commit/9e6e50503a5cb19d0536f575e4562ed3723ede9c))
* **release:** add automated release packaging ([cce04d3](https://github.com/aofei/wirehop/commit/cce04d3b8e5aaf0c95d5338e606d67469767c5ad))
