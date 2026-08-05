import Foundation

actor ProgressEmitter {
    typealias Stream = AsyncThrowingStream<Double, Error>
    typealias TerminationHandler = @Sendable () -> Task<Void, Never>

    struct Snapshot: Equatable, Sendable {
        let generation: UInt64
        let isActive: Bool
    }

    private struct Session {
        let generation: UInt64
        let stream: Stream
        let continuation: Stream.Continuation
    }

    private var session: Session?
    private var lastGeneration: UInt64 = 0
    private let terminationSchedulingGate: (@Sendable () async -> Void)?
    private let terminationDidRun: (@Sendable () async -> Void)?

    init(
        terminationSchedulingGate: (@Sendable () async -> Void)? = nil,
        terminationDidRun: (@Sendable () async -> Void)? = nil
    ) {
        self.terminationSchedulingGate = terminationSchedulingGate
        self.terminationDidRun = terminationDidRun
    }

    func ensureSession() async -> Stream {
        if let session {
            return session.stream
        }
        return startSession()
    }

    func currentStream() async -> Stream {
        await ensureSession()
    }

    func report(progress: Double) async {
        let clamped = min(max(progress, 0.0), 1.0)
        session?.continuation.yield(clamped)
    }

    func finishSession() async {
        guard let finished = detachCurrentSession() else { return }
        finished.continuation.yield(1.0)
        finished.continuation.finish()
    }

    func failSession(_ error: Error) async {
        guard let failed = detachCurrentSession() else { return }
        failed.continuation.finish(throwing: error)
    }

    func cancelSession() async {
        guard let cancelled = detachCurrentSession() else { return }
        cancelled.continuation.finish()
    }

    func snapshot() -> Snapshot {
        Snapshot(
            generation: session?.generation ?? lastGeneration,
            isActive: session != nil
        )
    }

    func handleTermination(generation: UInt64) {
        guard session?.generation == generation else { return }
        session = nil
    }

    func makeTerminationHandler(generation: UInt64) -> TerminationHandler {
        let schedulingGate = terminationSchedulingGate
        let didRun = terminationDidRun
        return { [weak self] in
            Task {
                await schedulingGate?()
                await self?.handleTermination(generation: generation)
                await didRun?()
            }
        }
    }

    private func startSession() -> Stream {
        if let session {
            return session.stream
        }

        lastGeneration &+= 1
        let generation = lastGeneration
        let (stream, continuation) = Stream.makeStream()
        let terminationHandler = makeTerminationHandler(generation: generation)
        session = Session(
            generation: generation,
            stream: stream,
            continuation: continuation
        )
        continuation.onTermination = { @Sendable _ in
            _ = terminationHandler()
        }
        continuation.yield(0.0)
        return stream
    }

    private func detachCurrentSession() -> Session? {
        defer { session = nil }
        return session
    }
}
