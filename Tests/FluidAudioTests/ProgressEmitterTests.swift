import XCTest

@testable import FluidAudio

private actor TerminationSchedulingGate {
    private var entered = false
    private var enteredWaiters: [CheckedContinuation<Void, Never>] = []
    private var releaseWaiters: [CheckedContinuation<Void, Never>] = []
    private var handled = false
    private var handledWaiters: [CheckedContinuation<Void, Never>] = []

    func pause() async {
        entered = true
        let waiters = enteredWaiters
        enteredWaiters.removeAll()
        waiters.forEach { $0.resume() }
        await withCheckedContinuation { releaseWaiters.append($0) }
    }

    func waitUntilEntered() async {
        if entered { return }
        await withCheckedContinuation { enteredWaiters.append($0) }
    }

    func release() {
        let waiters = releaseWaiters
        releaseWaiters.removeAll()
        waiters.forEach { $0.resume() }
    }

    func markHandled() {
        handled = true
        let waiters = handledWaiters
        handledWaiters.removeAll()
        waiters.forEach { $0.resume() }
    }

    func waitUntilHandled() async {
        if handled { return }
        await withCheckedContinuation { handledWaiters.append($0) }
    }
}

final class ProgressEmitterTests: XCTestCase {
    private enum ExpectedFailure: Error {
        case failed
    }

    func testFinishSessionPreparesNextGenerationBeforeReturning() async throws {
        let emitter = ProgressEmitter()
        let oldStream = await emitter.ensureSession()
        var oldIterator = oldStream.makeAsyncIterator()
        let oldInitial = try await oldIterator.next()
        XCTAssertEqual(oldInitial, 0.0)
        let before = await emitter.snapshot()

        await emitter.finishSession()

        let oldFinal = try await oldIterator.next()
        let oldEnd = try await oldIterator.next()
        XCTAssertEqual(oldFinal, 1.0)
        XCTAssertNil(oldEnd)
        let terminal = await emitter.snapshot()
        XCTAssertFalse(terminal.isActive)
        let newStream = await emitter.currentStream()
        var newIterator = newStream.makeAsyncIterator()
        let newInitial = try await newIterator.next()
        XCTAssertEqual(newInitial, 0.0)
        await emitter.report(progress: 0.25)
        let newProgress = try await newIterator.next()
        XCTAssertEqual(newProgress, 0.25)
        let after = await emitter.snapshot()
        XCTAssertTrue(after.isActive)
        XCTAssertEqual(after.generation, before.generation + 1)
    }

    func testFailSessionPreparesNextGenerationBeforeReturning() async throws {
        let emitter = ProgressEmitter()
        let oldStream = await emitter.ensureSession()
        var oldIterator = oldStream.makeAsyncIterator()
        let oldInitial = try await oldIterator.next()
        XCTAssertEqual(oldInitial, 0.0)
        let before = await emitter.snapshot()

        await emitter.failSession(ExpectedFailure.failed)

        do {
            _ = try await oldIterator.next()
            XCTFail("Expected the old progress stream to fail")
        } catch ExpectedFailure.failed {
            // Expected exact failure.
        }
        let terminal = await emitter.snapshot()
        XCTAssertFalse(terminal.isActive)
        let newStream = await emitter.currentStream()
        var newIterator = newStream.makeAsyncIterator()
        let newInitial = try await newIterator.next()
        XCTAssertEqual(newInitial, 0.0)
        await emitter.report(progress: 0.375)
        let newProgress = try await newIterator.next()
        XCTAssertEqual(newProgress, 0.375)
        let after = await emitter.snapshot()
        XCTAssertTrue(after.isActive)
        XCTAssertEqual(after.generation, before.generation + 1)
    }

    func testCancelSessionPreparesNextGenerationBeforeReturning() async throws {
        let emitter = ProgressEmitter()
        let oldStream = await emitter.ensureSession()
        var oldIterator = oldStream.makeAsyncIterator()
        let oldInitial = try await oldIterator.next()
        XCTAssertEqual(oldInitial, 0.0)
        let before = await emitter.snapshot()

        await emitter.cancelSession()

        let oldEnd = try await oldIterator.next()
        XCTAssertNil(oldEnd)
        let terminal = await emitter.snapshot()
        XCTAssertFalse(terminal.isActive)
        let newStream = await emitter.currentStream()
        var newIterator = newStream.makeAsyncIterator()
        let newInitial = try await newIterator.next()
        XCTAssertEqual(newInitial, 0.0)
        await emitter.report(progress: 0.5)
        let newProgress = try await newIterator.next()
        XCTAssertEqual(newProgress, 0.5)
        let after = await emitter.snapshot()
        XCTAssertTrue(after.isActive)
        XCTAssertEqual(after.generation, before.generation + 1)
    }

    func testLateTerminationCannotReplaceNewerGeneration() async throws {
        let emitter = ProgressEmitter()
        _ = await emitter.ensureSession()
        let first = await emitter.snapshot()
        await emitter.finishSession()
        let replacementStream = await emitter.currentStream()
        var replacementIterator = replacementStream.makeAsyncIterator()
        let replacementInitial = try await replacementIterator.next()
        XCTAssertEqual(replacementInitial, 0.0)
        let current = await emitter.snapshot()

        await emitter.handleTermination(generation: first.generation)

        let afterLateTermination = await emitter.snapshot()
        XCTAssertEqual(afterLateTermination, current)
        XCTAssertTrue(afterLateTermination.isActive)
        await emitter.report(progress: 0.625)
        let replacementProgress = try await replacementIterator.next()
        XCTAssertEqual(replacementProgress, 0.625)
    }

    func testTerminationHandlerCapturesCreationGeneration() async {
        let emitter = ProgressEmitter()
        _ = await emitter.ensureSession()
        let first = await emitter.snapshot()
        let oldTermination = await emitter.makeTerminationHandler(
            generation: first.generation
        )
        await emitter.finishSession()
        _ = await emitter.currentStream()
        let current = await emitter.snapshot()

        await oldTermination().value

        let afterOldTermination = await emitter.snapshot()
        XCTAssertEqual(afterOldTermination, current)
    }

    func testInstalledTerminationHandlerUsesCreationGeneration() async throws {
        let gate = TerminationSchedulingGate()
        let emitter = ProgressEmitter(
            terminationSchedulingGate: { await gate.pause() },
            terminationDidRun: { await gate.markHandled() }
        )
        let oldStream = await emitter.ensureSession()
        var oldIterator = oldStream.makeAsyncIterator()
        let oldInitial = try await oldIterator.next()
        XCTAssertEqual(oldInitial, 0.0)

        await emitter.finishSession()
        await gate.waitUntilEntered()
        let replacementStream = await emitter.currentStream()
        var replacementIterator = replacementStream.makeAsyncIterator()
        let replacementInitial = try await replacementIterator.next()
        XCTAssertEqual(replacementInitial, 0.0)

        await gate.release()
        await gate.waitUntilHandled()

        let afterDelayedTermination = await emitter.snapshot()
        guard afterDelayedTermination.isActive else {
            XCTFail("Delayed prior-generation termination cleared replacement")
            return
        }
        await emitter.report(progress: 0.75)
        let replacementProgress = try await replacementIterator.next()
        XCTAssertEqual(replacementProgress, 0.75)
    }

    func testAsrManagerExposesAwaitableProgressSessionCancellation() async throws {
        let manager = AsrManager()
        let oldStream = await manager.transcriptionProgressStream
        var oldIterator = oldStream.makeAsyncIterator()
        let oldInitial = try await oldIterator.next()
        XCTAssertEqual(oldInitial, 0.0)

        await manager.cancelTranscriptionProgressSession()

        let oldEnd = try await oldIterator.next()
        XCTAssertNil(oldEnd)
        let newStream = await manager.transcriptionProgressStream
        var newIterator = newStream.makeAsyncIterator()
        let newInitial = try await newIterator.next()
        XCTAssertEqual(newInitial, 0.0)
    }
}
