import UIKit

final class SceneDelegate: UIResponder, UIWindowSceneDelegate {
    var window: UIWindow?
    private var rootViewController: WebShellViewController?
    private var backgroundTaskID: UIBackgroundTaskIdentifier = .invalid

    func scene(
        _ scene: UIScene,
        willConnectTo session: UISceneSession,
        options connectionOptions: UIScene.ConnectionOptions
    ) {
        guard let windowScene = scene as? UIWindowScene else { return }
        let window = UIWindow(windowScene: windowScene)
        let controller = WebShellViewController()
        rootViewController = controller
        window.rootViewController = controller
        self.window = window
        window.makeKeyAndVisible()
    }

    func sceneDidEnterBackground(_ scene: UIScene) {
        endBackgroundTaskIfNeeded()
        backgroundTaskID = UIApplication.shared.beginBackgroundTask(withName: "CFDataPause") { [weak self] in
            self?.endBackgroundTaskIfNeeded()
        }
        DispatchQueue.global(qos: .utility).async { [weak self] in
            let interrupted = BackendService.shared.pauseForBackground()
            DispatchQueue.main.async {
                if interrupted {
                    self?.rootViewController?.notifyPausedForBackground()
                }
                self?.endBackgroundTaskIfNeeded()
            }
        }
    }

    func sceneWillEnterForeground(_ scene: UIScene) {
        endBackgroundTaskIfNeeded()
        rootViewController?.handleReturnToForeground()
    }

    private func endBackgroundTaskIfNeeded() {
        if backgroundTaskID != .invalid {
            UIApplication.shared.endBackgroundTask(backgroundTaskID)
            backgroundTaskID = .invalid
        }
    }
}
