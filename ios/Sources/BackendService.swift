import Foundation
import CFDataMobile

final class BackendService {
    static let shared = BackendService()

    private let queue = DispatchQueue(label: "com.cfdata.web.ios.backend", qos: .userInitiated)
    private let listenAddress = "127.0.0.1:13335"
    private var currentBaseURL: URL?

    private init() {}

    var dataDirectoryURL: URL {
        let base = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
        return base.appendingPathComponent("CFData", isDirectory: true)
    }

    func start(completion: @escaping (Result<URL, Error>) -> Void) {
        queue.async { [weak self] in
            guard let self = self else { return }
            do {
                let dataDir = try self.prepareDataDirectory()
                let url = try self.startOrReuse(dataDir: dataDir)
                DispatchQueue.main.async {
                    completion(.success(url))
                }
            } catch {
                DispatchQueue.main.async {
                    completion(.failure(error))
                }
            }
        }
    }

    func pauseForBackground() -> Bool {
        return MobilePause()
    }

    func resume(completion: @escaping (Result<URL, Error>) -> Void) {
        queue.async { [weak self] in
            guard let self = self else { return }
            do {
                var resumeError: NSError?
                let resumed = MobileResume(&resumeError)
                if !resumed || resumeError != nil {
                    // 服务尚未初始化或原端口不可用时，回退完整启动流程。
                    let dataDir = try self.prepareDataDirectory()
                    let url = try self.startOrReuse(dataDir: dataDir)
                    DispatchQueue.main.async { completion(.success(url)) }
                    return
                }
                let rawURL = MobileBaseURL()
                guard let url = URL(string: rawURL), !rawURL.isEmpty else {
                    throw NSError(
                        domain: "CFDataBackend",
                        code: -1,
                        userInfo: [NSLocalizedDescriptionKey: "本地服务返回了无效地址"]
                    )
                }
                if !self.isReachable(baseURL: url) {
                    var stopErr: NSError?
                    _ = MobileStop(&stopErr)
                    let dataDir = try self.prepareDataDirectory()
                    let restarted = try self.startOrReuse(dataDir: dataDir)
                    DispatchQueue.main.async { completion(.success(restarted)) }
                    return
                }
                self.currentBaseURL = url
                DispatchQueue.main.async { completion(.success(url)) }
            } catch {
                DispatchQueue.main.async { completion(.failure(error)) }
            }
        }
    }

    func stop() {
        var error: NSError?
        _ = MobileStop(&error)
        currentBaseURL = nil
    }

    private func startOrReuse(dataDir: URL) throws -> URL {
        // 优先尝试固定回环端口（便于保留前端 localStorage 同源状态）；被占用时回退系统随机端口。
        var startError: NSError?
        var started = MobileStart(dataDir.path, listenAddress, &startError)
        if !started {
            startError = nil
            started = MobileStart(dataDir.path, "127.0.0.1:0", &startError)
        }
        if !started {
            if let err = startError {
                throw err
            }
            throw NSError(
                domain: "CFDataBackend",
                code: -2,
                userInfo: [NSLocalizedDescriptionKey: "本地服务启动失败"]
            )
        }
        let rawURL = MobileBaseURL()
        guard let url = URL(string: rawURL), !rawURL.isEmpty else {
            throw NSError(
                domain: "CFDataBackend",
                code: -3,
                userInfo: [NSLocalizedDescriptionKey: "本地服务启动成功但未返回监听地址"]
            )
        }
        try waitUntilReady(baseURL: url, timeout: 12.0)
        currentBaseURL = url
        return url
    }

    private func prepareDataDirectory() throws -> URL {
        let fm = FileManager.default
        let dir = dataDirectoryURL
        try fm.createDirectory(at: dir, withIntermediateDirectories: true)
        copyBundledAssetsIfNeeded(to: dir)
        return dir
    }

    private func copyBundledAssetsIfNeeded(to dataDir: URL) {
        guard let bundleAssets = Bundle.main.url(forResource: "assets", withExtension: nil) else {
            return
        }
        let fm = FileManager.default
        let destAssets = dataDir.appendingPathComponent("assets", isDirectory: true)
        try? fm.createDirectory(at: destAssets, withIntermediateDirectories: true)

        guard let entries = try? fm.contentsOfDirectory(
            at: bundleAssets,
            includingPropertiesForKeys: nil,
            options: [.skipsHiddenFiles]
        ) else {
            return
        }
        for src in entries {
            let dst = destAssets.appendingPathComponent(src.lastPathComponent)
            if !fm.fileExists(atPath: dst.path) {
                try? fm.copyItem(at: src, to: dst)
            }
        }
    }

    private func waitUntilReady(baseURL: URL, timeout: TimeInterval) throws {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if isReachable(baseURL: baseURL) {
                return
            }
            Thread.sleep(forTimeInterval: 0.15)
        }
        throw NSError(
            domain: "CFDataBackend",
            code: -4,
            userInfo: [NSLocalizedDescriptionKey: "等待本地服务就绪超时"]
        )
    }

    private func isReachable(baseURL: URL) -> Bool {
        let probeURL = baseURL.appendingPathComponent("favicon.svg")
        var request = URLRequest(url: probeURL)
        request.timeoutInterval = 0.8
        let semaphore = DispatchSemaphore(value: 0)
        var ok = false
        let task = URLSession.shared.dataTask(with: request) { _, response, _ in
            if let http = response as? HTTPURLResponse, http.statusCode < 500 {
                ok = true
            }
            semaphore.signal()
        }
        task.resume()
        _ = semaphore.wait(timeout: .now() + 1.0)
        return ok
    }
}
