import UIKit
import WebKit

final class WebShellViewController: UIViewController {
    private static let themeModeKey = "cfdata.ios.theme_mode"
    private static let maxExportBytes: Int64 = 64 * 1024 * 1024

    private var webView: WKWebView!
    private var baseURL: URL?
    private var isDarkStatusBar = false
    private var hasNotifiedAppReady = false
    private var readyFallbackWorkItem: DispatchWorkItem?
    private var activeExports: [String: PendingExport] = [:]

    private let overlayView = UIView()
    private let cardView = UIView()
    private let titleLabel = UILabel()
    private let messageLabel = UILabel()
    private let spinner = UIActivityIndicatorView(style: .large)
    private let retryButton = UIButton(type: .system)

    private struct PendingExport {
        let fileURL: URL
        let handle: FileHandle
        var bytesWritten: Int64
    }

    override var preferredStatusBarStyle: UIStatusBarStyle {
        return isDarkStatusBar ? .lightContent : .darkContent
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        isDarkStatusBar = resolveInitialDarkMode()
        setupWebView()
        setupOverlay()
        applyNativeTheme(dark: isDarkStatusBar)
        cleanupStaleExports()
        startBackendAndLoad()
    }

    deinit {
        readyFallbackWorkItem?.cancel()
        closeAllExports(deleteFiles: true)
    }

    override func traitCollectionDidChange(_ previousTraitCollection: UITraitCollection?) {
        super.traitCollectionDidChange(previousTraitCollection)
        guard previousTraitCollection?.userInterfaceStyle != traitCollection.userInterfaceStyle else {
            return
        }
        let systemDark = traitCollection.userInterfaceStyle == .dark
        let storedMode = UserDefaults.standard.string(forKey: Self.themeModeKey) ?? "auto"
        if storedMode == "auto" {
            applyNativeTheme(dark: systemDark)
        }
        syncSystemThemeToWeb(dark: systemDark)
    }

    func notifyPausedForBackground() {
        let js = """
        try {
          window.dispatchEvent(new CustomEvent('cfdata:ios-paused'));
        } catch (e) {}
        """
        webView?.evaluateJavaScript(js, completionHandler: nil)
    }

    func handleReturnToForeground() {
        BackendService.shared.resume { [weak self] result in
            guard let self = self else { return }
            switch result {
            case .success(let url):
                let needReload = (self.baseURL != url) || (self.webView.url == nil)
                self.baseURL = url
                if needReload {
                    self.loadHomePage(url: url)
                }
            case .failure(let error):
                self.showStartupError(error.localizedDescription)
            }
        }
    }

    // MARK: - Setup

    private func setupWebView() {
        let userContentController = WKUserContentController()
        let script = WKUserScript(
            source: WebBridgeScript.injectionJS,
            injectionTime: .atDocumentStart,
            forMainFrameOnly: true
        )
        userContentController.addUserScript(script)
        userContentController.add(WeakScriptMessageHandler(delegate: self), name: WebBridgeScript.handlerName)

        let config = WKWebViewConfiguration()
        config.userContentController = userContentController
        config.defaultWebpagePreferences.allowsContentJavaScript = true
        config.allowsInlineMediaPlayback = true

        webView = WKWebView(frame: .zero, configuration: config)
        webView.translatesAutoresizingMaskIntoConstraints = false
        webView.navigationDelegate = self
        webView.uiDelegate = self
        webView.isOpaque = false
        webView.scrollView.contentInsetAdjustmentBehavior = .automatic
        webView.allowsBackForwardNavigationGestures = false

        view.addSubview(webView)
        NSLayoutConstraint.activate([
            webView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            webView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            webView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            webView.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
    }

    private func setupOverlay() {
        overlayView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(overlayView)
        NSLayoutConstraint.activate([
            overlayView.topAnchor.constraint(equalTo: view.topAnchor),
            overlayView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            overlayView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            overlayView.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])

        cardView.translatesAutoresizingMaskIntoConstraints = false
        cardView.layer.cornerRadius = 20
        cardView.layer.borderWidth = 1
        overlayView.addSubview(cardView)

        titleLabel.translatesAutoresizingMaskIntoConstraints = false
        titleLabel.text = "CFData-WEB"
        titleLabel.font = .systemFont(ofSize: 22, weight: .bold)
        titleLabel.textAlignment = .center

        messageLabel.translatesAutoresizingMaskIntoConstraints = false
        messageLabel.text = "正在启动本地服务..."
        messageLabel.font = .systemFont(ofSize: 15)
        messageLabel.textAlignment = .center
        messageLabel.numberOfLines = 0

        spinner.translatesAutoresizingMaskIntoConstraints = false
        spinner.startAnimating()

        retryButton.translatesAutoresizingMaskIntoConstraints = false
        retryButton.setTitle("重试启动", for: .normal)
        retryButton.titleLabel?.font = .systemFont(ofSize: 16, weight: .semibold)
        retryButton.layer.cornerRadius = 10
        retryButton.backgroundColor = UIColor(red: 79/255, green: 70/255, blue: 229/255, alpha: 1)
        retryButton.setTitleColor(.white, for: .normal)
        retryButton.contentEdgeInsets = UIEdgeInsets(top: 10, left: 22, bottom: 10, right: 22)
        retryButton.isHidden = true
        retryButton.addTarget(self, action: #selector(handleRetryTapped), for: .touchUpInside)

        let stack = UIStackView(arrangedSubviews: [titleLabel, messageLabel, spinner, retryButton])
        stack.translatesAutoresizingMaskIntoConstraints = false
        stack.axis = .vertical
        stack.alignment = .center
        stack.spacing = 14
        cardView.addSubview(stack)

        NSLayoutConstraint.activate([
            cardView.centerXAnchor.constraint(equalTo: overlayView.centerXAnchor),
            cardView.centerYAnchor.constraint(equalTo: overlayView.centerYAnchor),
            cardView.widthAnchor.constraint(lessThanOrEqualTo: overlayView.widthAnchor, multiplier: 0.84),
            cardView.widthAnchor.constraint(greaterThanOrEqualToConstant: 260),
            stack.topAnchor.constraint(equalTo: cardView.topAnchor, constant: 26),
            stack.leadingAnchor.constraint(equalTo: cardView.leadingAnchor, constant: 24),
            stack.trailingAnchor.constraint(equalTo: cardView.trailingAnchor, constant: -24),
            stack.bottomAnchor.constraint(equalTo: cardView.bottomAnchor, constant: -26),
        ])
    }

    // MARK: - Startup

    private func startBackendAndLoad() {
        showLoading("正在启动本地服务...")
        BackendService.shared.start { [weak self] result in
            guard let self = self else { return }
            switch result {
            case .success(let url):
                self.baseURL = url
                self.loadHomePage(url: url)
            case .failure(let error):
                self.showStartupError("本地服务启动失败：\n\(error.localizedDescription)")
            }
        }
    }

    private func loadHomePage(url: URL) {
        showLoading("正在加载界面...")
        scheduleReadyFallback()
        var request = URLRequest(url: url)
        request.cachePolicy = .reloadIgnoringLocalCacheData
        webView.load(request)
    }

    @objc private func handleRetryTapped() {
        BackendService.shared.stop()
        startBackendAndLoad()
    }

    private func showLoading(_ message: String) {
        overlayView.isHidden = false
        overlayView.alpha = 1
        titleLabel.text = "CFData-WEB"
        messageLabel.text = message
        spinner.isHidden = false
        spinner.startAnimating()
        retryButton.isHidden = true
        applyNativeTheme(dark: isDarkStatusBar)
    }

    private func showStartupError(_ message: String) {
        readyFallbackWorkItem?.cancel()
        overlayView.isHidden = false
        overlayView.alpha = 1
        titleLabel.text = "启动失败"
        titleLabel.textColor = isDarkStatusBar
            ? UIColor(red: 252/255, green: 165/255, blue: 165/255, alpha: 1)
            : UIColor(red: 185/255, green: 28/255, blue: 28/255, alpha: 1)
        messageLabel.text = message
        spinner.stopAnimating()
        spinner.isHidden = true
        retryButton.isHidden = false
    }

    private func scheduleReadyFallback() {
        readyFallbackWorkItem?.cancel()
        let item = DispatchWorkItem { [weak self] in
            self?.hideOverlay()
        }
        readyFallbackWorkItem = item
        DispatchQueue.main.asyncAfter(deadline: .now() + 12.0, execute: item)
    }

    private func hideOverlay() {
        readyFallbackWorkItem?.cancel()
        guard !overlayView.isHidden else { return }
        UIView.animate(withDuration: 0.2, animations: {
            self.overlayView.alpha = 0
        }, completion: { _ in
            self.overlayView.isHidden = true
        })
    }

    // MARK: - Theme

    private func resolveInitialDarkMode() -> Bool {
        let mode = UserDefaults.standard.string(forKey: Self.themeModeKey) ?? "auto"
        switch mode {
        case "light": return false
        case "dark": return true
        default: return traitCollection.userInterfaceStyle == .dark
        }
    }

    private func applyNativeTheme(dark: Bool) {
        isDarkStatusBar = dark
        let bg = dark
            ? UIColor(red: 11/255, green: 16/255, blue: 32/255, alpha: 1)
            : UIColor(red: 244/255, green: 246/255, blue: 252/255, alpha: 1)
        let card = dark
            ? UIColor(red: 20/255, green: 27/255, blue: 48/255, alpha: 1)
            : UIColor.white
        let border = dark
            ? UIColor(red: 42/255, green: 53/255, blue: 84/255, alpha: 0.7)
            : UIColor(red: 219/255, green: 225/255, blue: 239/255, alpha: 0.8)
        let titleColor = dark
            ? UIColor(red: 233/255, green: 237/255, blue: 249/255, alpha: 1)
            : UIColor(red: 26/255, green: 32/255, blue: 56/255, alpha: 1)
        let msgColor = dark
            ? UIColor(red: 154/255, green: 166/255, blue: 194/255, alpha: 1)
            : UIColor(red: 91/255, green: 101/255, blue: 128/255, alpha: 1)

        view.backgroundColor = bg
        webView?.backgroundColor = bg
        webView?.scrollView.backgroundColor = bg
        overlayView.backgroundColor = bg
        cardView.backgroundColor = card
        cardView.layer.borderColor = border.cgColor
        if retryButton.isHidden {
            titleLabel.textColor = titleColor
        }
        messageLabel.textColor = msgColor
        spinner.color = dark ? .white : .darkGray
        setNeedsStatusBarAppearanceUpdate()
    }

    private func syncSystemThemeToWeb(dark: Bool) {
        let flag = dark ? "true" : "false"
        let js = "try{window.dispatchEvent(new CustomEvent('cfdata:native-theme',{detail:{dark:\(flag)}}));}catch(e){}"
        webView?.evaluateJavaScript(js, completionHandler: nil)
    }

    // MARK: - Export & Share

    private func exportCacheDirectory() -> URL {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent("cfdata-exports", isDirectory: true)
        try? FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        return dir
    }

    private func cleanupStaleExports() {
        let dir = exportCacheDirectory()
        if let files = try? FileManager.default.contentsOfDirectory(at: dir, includingPropertiesForKeys: nil) {
            for f in files {
                try? FileManager.default.removeItem(at: f)
            }
        }
    }

    private func sanitizeFilename(_ raw: String) -> String {
        let invalid = CharacterSet(charactersIn: "\\/:*?\"<>|\n\r")
        let cleaned = raw.components(separatedBy: invalid).joined(separator: "_").trimmingCharacters(in: .whitespacesAndNewlines)
        return cleaned.isEmpty ? "cfdata-results.txt" : cleaned
    }

    private func presentShareSheet(for fileURL: URL) {
        let activity = UIActivityViewController(activityItems: [fileURL], applicationActivities: nil)
        if let popover = activity.popoverPresentationController {
            popover.sourceView = view
            popover.sourceRect = CGRect(x: view.bounds.midX, y: view.bounds.midY, width: 1, height: 1)
            popover.permittedArrowDirections = []
        }
        present(activity, animated: true)
    }

    private func downloadLocalURL(urlString: String, filename: String) {
        guard let url = URL(string: urlString),
              let base = baseURL,
              url.host == base.host,
              url.port == base.port else {
            return
        }
        let targetName = sanitizeFilename(filename)
        let dest = exportCacheDirectory().appendingPathComponent(targetName)
        let task = URLSession.shared.downloadTask(with: url) { [weak self] tmpURL, response, error in
            guard let self = self else { return }
            if let error = error {
                DispatchQueue.main.async {
                    self.showAlert(title: "下载失败", message: error.localizedDescription)
                }
                return
            }
            guard let tmpURL = tmpURL,
                  let http = response as? HTTPURLResponse,
                  (200..<300).contains(http.statusCode) else {
                DispatchQueue.main.async {
                    self.showAlert(title: "下载失败", message: "服务端未返回可下载的文件内容")
                }
                return
            }
            do {
                try? FileManager.default.removeItem(at: dest)
                try FileManager.default.moveItem(at: tmpURL, to: dest)
                DispatchQueue.main.async {
                    self.presentShareSheet(for: dest)
                }
            } catch {
                DispatchQueue.main.async {
                    self.showAlert(title: "保存失败", message: error.localizedDescription)
                }
            }
        }
        task.resume()
    }

    private func closeAllExports(deleteFiles: Bool) {
        for (_, item) in activeExports {
            try? item.handle.close()
            if deleteFiles {
                try? FileManager.default.removeItem(at: item.fileURL)
            }
        }
        activeExports.removeAll()
    }

    private func showAlert(title: String, message: String) {
        let alert = UIAlertController(title: title, message: message, preferredStyle: .alert)
        alert.addAction(UIAlertAction(title: "确定", style: .default))
        present(alert, animated: true)
    }
}

// MARK: - WKScriptMessageHandler

extension WebShellViewController: WKScriptMessageHandler {
    func userContentController(_ userContentController: WKUserContentController, didReceive message: WKScriptMessage) {
        guard message.name == WebBridgeScript.handlerName,
              let body = message.body as? [String: Any],
              let action = body["action"] as? String else {
            return
        }

        switch action {
        case "appReady":
            hasNotifiedAppReady = true
            hideOverlay()

        case "copyText":
            if let text = body["text"] as? String {
                UIPasteboard.general.string = text
            }

        case "themeMode":
            if let mode = body["mode"] as? String, ["light", "dark", "auto"].contains(mode) {
                UserDefaults.standard.set(mode, forKey: Self.themeModeKey)
            }

        case "themeDark":
            if let dark = body["dark"] as? Bool {
                applyNativeTheme(dark: dark)
            }

        case "exportBegin":
            guard let id = body["id"] as? String else { return }
            let rawName = (body["filename"] as? String) ?? "cfdata-results.txt"
            let fileURL = exportCacheDirectory().appendingPathComponent(sanitizeFilename(rawName))
            try? FileManager.default.removeItem(at: fileURL)
            FileManager.default.createFile(atPath: fileURL.path, contents: nil)
            if let handle = try? FileHandle(forWritingTo: fileURL) {
                activeExports[id] = PendingExport(fileURL: fileURL, handle: handle, bytesWritten: 0)
            }

        case "exportChunk":
            guard let id = body["id"] as? String,
                  var pending = activeExports[id],
                  let b64 = body["data"] as? String,
                  let data = Data(base64Encoded: b64) else {
                return
            }
            if pending.bytesWritten + Int64(data.count) > Self.maxExportBytes {
                try? pending.handle.close()
                try? FileManager.default.removeItem(at: pending.fileURL)
                activeExports.removeValue(forKey: id)
                showAlert(title: "导出取消", message: "导出内容超过 64 MiB 上限")
                return
            }
            do {
                try pending.handle.write(contentsOf: data)
                pending.bytesWritten += Int64(data.count)
                activeExports[id] = pending
            } catch {
                try? pending.handle.close()
                try? FileManager.default.removeItem(at: pending.fileURL)
                activeExports.removeValue(forKey: id)
            }

        case "exportFinish":
            guard let id = body["id"] as? String,
                  let pending = activeExports.removeValue(forKey: id) else {
                return
            }
            try? pending.handle.close()
            presentShareSheet(for: pending.fileURL)

        case "exportAbort":
            if let id = body["id"] as? String,
               let pending = activeExports.removeValue(forKey: id) {
                try? pending.handle.close()
                try? FileManager.default.removeItem(at: pending.fileURL)
            }
            if let msg = body["message"] as? String, !msg.isEmpty {
                showAlert(title: "导出失败", message: msg)
            }

        case "downloadUrl":
            if let url = body["url"] as? String {
                let filename = (body["filename"] as? String) ?? "cfdata-debug.log"
                downloadLocalURL(urlString: url, filename: filename)
            }

        case "toast":
            if let msg = body["message"] as? String, !msg.isEmpty {
                showAlert(title: "提示", message: msg)
            }

        default:
            break
        }
    }
}

// MARK: - WKNavigationDelegate & WKUIDelegate

extension WebShellViewController: WKNavigationDelegate, WKUIDelegate {
    func webView(
        _ webView: WKWebView,
        decidePolicyFor navigationAction: WKNavigationAction,
        decisionHandler: @escaping (WKNavigationActionPolicy) -> Void
    ) {
        guard let url = navigationAction.request.url else {
            decisionHandler(.allow)
            return
        }
        // 外部链接交给系统 Safari 打开，保持主应用留在本地服务页。
        if let base = baseURL,
           (url.scheme == "http" || url.scheme == "https"),
           (url.host != base.host || url.port != base.port) {
            UIApplication.shared.open(url)
            decisionHandler(.cancel)
            return
        }
        decisionHandler(.allow)
    }

    func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) {
        syncSystemThemeToWeb(dark: traitCollection.userInterfaceStyle == .dark)
    }

    func webView(_ webView: WKWebView, didFailProvisionalNavigation navigation: WKNavigation!, withError error: Error) {
        let nsError = error as NSError
        if nsError.domain == NSURLErrorDomain && nsError.code == NSURLErrorCancelled {
            return
        }
        showStartupError("界面加载失败：\n\(error.localizedDescription)")
    }

    func webViewWebContentProcessDidTerminate(_ webView: WKWebView) {
        if let url = baseURL {
            loadHomePage(url: url)
        } else {
            startBackendAndLoad()
        }
    }

    func webView(
        _ webView: WKWebView,
        createWebViewWith configuration: WKWebViewConfiguration,
        for navigationAction: WKNavigationAction,
        windowFeatures: WKWindowFeatures
    ) -> WKWebView? {
        if let url = navigationAction.request.url {
            UIApplication.shared.open(url)
        }
        return nil
    }

    func webView(
        _ webView: WKWebView,
        runJavaScriptAlertPanelWithMessage message: String,
        initiatedByFrame frame: WKFrameInfo,
        completionHandler: @escaping () -> Void
    ) {
        let alert = UIAlertController(title: nil, message: message, preferredStyle: .alert)
        alert.addAction(UIAlertAction(title: "确定", style: .default) { _ in completionHandler() })
        present(alert, animated: true)
    }

    func webView(
        _ webView: WKWebView,
        runJavaScriptConfirmPanelWithMessage message: String,
        initiatedByFrame frame: WKFrameInfo,
        completionHandler: @escaping (Bool) -> Void
    ) {
        let alert = UIAlertController(title: nil, message: message, preferredStyle: .alert)
        alert.addAction(UIAlertAction(title: "取消", style: .cancel) { _ in completionHandler(false) })
        alert.addAction(UIAlertAction(title: "确定", style: .default) { _ in completionHandler(true) })
        present(alert, animated: true)
    }
}

// MARK: - WeakScriptMessageHandler

private final class WeakScriptMessageHandler: NSObject, WKScriptMessageHandler {
    weak var delegate: WKScriptMessageHandler?

    init(delegate: WKScriptMessageHandler) {
        self.delegate = delegate
    }

    func userContentController(_ userContentController: WKUserContentController, didReceive message: WKScriptMessage) {
        delegate?.userContentController(userContentController, didReceive: message)
    }
}
