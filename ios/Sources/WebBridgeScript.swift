import Foundation

enum WebBridgeScript {
    static let handlerName = "cfdataIOS"

    static let injectionJS: String = """
    (function() {
      if (window.__cfdataIOSBridgeInstalled) return;
      window.__cfdataIOSBridgeInstalled = true;

      function post(payload) {
        try {
          if (window.webkit && window.webkit.messageHandlers && window.webkit.messageHandlers.cfdataIOS) {
            window.webkit.messageHandlers.cfdataIOS.postMessage(payload);
            return true;
          }
        } catch (e) {}
        return false;
      }

      // 1) 剪贴板桥接：在 WKWebView 非 HTTPS 127.0.0.1 场景下提供可靠的 navigator.clipboard.writeText。
      var clipboardImpl = {
        writeText: function(text) {
          return new Promise(function(resolve, reject) {
            var ok = post({ action: 'copyText', text: String(text == null ? '' : text) });
            if (ok) {
              resolve();
            } else {
              reject(new Error('iOS clipboard bridge unavailable'));
            }
          });
        }
      };
      try {
        if (!navigator.clipboard) {
          Object.defineProperty(navigator, 'clipboard', {
            configurable: true,
            value: clipboardImpl
          });
        } else {
          navigator.clipboard.writeText = clipboardImpl.writeText;
        }
      } catch (e) {
        try {
          Object.defineProperty(navigator, 'clipboard', {
            configurable: true,
            get: function() { return clipboardImpl; }
          });
        } catch (e2) {}
      }

      // 2) Blob + <a download> 与同源 URL 下载桥接：分片读取或流式下载后交给系统分享/存储。
      var blobs = new Map();
      var origCreate = URL.createObjectURL;
      var origRevoke = URL.revokeObjectURL;
      var origClick = HTMLAnchorElement.prototype.click;
      var CHUNK_SIZE = 256 * 1024;
      var MAX_EXPORT_BYTES = 64 * 1024 * 1024;
      var nextExportId = 1;

      URL.createObjectURL = function(blob) {
        var url = origCreate.call(URL, blob);
        try { blobs.set(url, blob); } catch (e) {}
        return url;
      };

      URL.revokeObjectURL = function(url) {
        try { setTimeout(function() { blobs.delete(url); }, 5000); } catch (e) {}
        return origRevoke.call(URL, url);
      };

      function toBase64(buf) {
        var bytes = new Uint8Array(buf);
        var binary = '';
        var step = 0x8000;
        for (var i = 0; i < bytes.length; i += step) {
          binary += String.fromCharCode.apply(null, bytes.subarray(i, i + step));
        }
        return btoa(binary);
      }

      function saveBlob(blob, filename) {
        if (!blob) return;
        if (blob.size > MAX_EXPORT_BYTES) {
          post({ action: 'toast', message: '导出内容过大（超过 64 MiB），已取消' });
          return;
        }
        var id = 'exp-' + (nextExportId++);
        if (!post({ action: 'exportBegin', id: id, filename: filename || 'cfdata-results.txt', mime: blob.type || '' })) {
          return;
        }
        var off = 0;
        function fail(msg) {
          post({ action: 'exportAbort', id: id, message: msg || '导出失败' });
        }
        function next() {
          if (off >= blob.size) {
            post({ action: 'exportFinish', id: id });
            return;
          }
          var end = Math.min(off + CHUNK_SIZE, blob.size);
          var reader = new FileReader();
          reader.onload = function() {
            try {
              var b64 = toBase64(reader.result);
              if (!post({ action: 'exportChunk', id: id, data: b64 })) {
                fail('导出写入中断');
                return;
              }
              off = end;
              next();
            } catch (e) {
              fail('导出编码失败');
            }
          };
          reader.onerror = function() { fail('读取导出内容失败'); };
          reader.readAsArrayBuffer(blob.slice(off, end));
        }
        try { next(); } catch (e) { fail('导出失败'); }
      }

      HTMLAnchorElement.prototype.click = function() {
        try {
          var hasDownload = this.hasAttribute && this.hasAttribute('download');
          if (hasDownload) {
            var filename = this.getAttribute('download') || 'cfdata-results.txt';
            var rawHref = this.getAttribute('href') || '';
            var resolvedHref = this.href || rawHref;
            var blob = blobs.get(resolvedHref) || blobs.get(rawHref);
            if (blob) {
              saveBlob(blob, filename);
              return;
            }
            if (resolvedHref && resolvedHref.indexOf('http://127.0.0.1:') === 0) {
              post({ action: 'downloadUrl', url: resolvedHref, filename: filename });
              return;
            }
          }
        } catch (e) {}
        return origClick.apply(this, arguments);
      };

      // 3) 兼容前端已有的主题同步接口（window.CFDataAndroid），实时同步状态栏外观。
      window.CFDataAndroid = {
        setThemeMode: function(mode) {
          post({ action: 'themeMode', mode: String(mode || 'auto') });
        },
        setDarkModeStatusBar: function(dark) {
          post({ action: 'themeDark', dark: Boolean(dark) });
        }
      };

      // 4) 前端就绪监听：收到 cfdata:ready 后通知原生壳隐藏加载遮罩。
      var readyNotified = false;
      function notifyReady() {
        if (readyNotified) return;
        readyNotified = true;
        post({ action: 'appReady' });
      }
      if (document.documentElement && document.documentElement.dataset && document.documentElement.dataset.cfdataReady === 'true') {
        notifyReady();
      } else {
        window.addEventListener('cfdata:ready', notifyReady);
        var started = Date.now();
        var timer = setInterval(function() {
          if (document.documentElement && document.documentElement.dataset && document.documentElement.dataset.cfdataReady === 'true') {
            notifyReady();
          } else if (Date.now() - started >= 10000) {
            notifyReady();
          }
          if (readyNotified) {
            clearInterval(timer);
            window.removeEventListener('cfdata:ready', notifyReady);
          }
        }, 250);
      }
    })();
    """
}
