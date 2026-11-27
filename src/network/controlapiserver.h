#pragma once

#include <QJsonObject>
#include <QObject>
#include <QThread>

class ControlApiWorker;
class PlayerManager;
class EffectsManager;

/// Localhost-only line-delimited JSON control API; off unless
/// --control-api-port is supplied. ping/get/gain-set/subscribe/unsubscribe use
/// a dedicated event loop, not the GUI loop. ControlObject access is thread-safe.
/// FX writes use high-priority GUI events to preserve the effect-engine pipe's
/// single producer; their ACK is sent only after that owner-thread handler ran.
/// Socket/proxy creation and destruction stay on that worker thread.
/// load is dispatched asynchronously to the owning GUI thread; its reply is
/// sent only after PlayerManager accepted the load. No worker ever waits on GUI.
/// Replies echo optional request id; change notifications keep their old shape.
class ControlApiServer : public QObject {
    Q_OBJECT
  public:
    ControlApiServer(quint16 port,
            PlayerManager* pPlayerManager,
            QObject* pParent = nullptr);
    ControlApiServer(quint16 port, PlayerManager* pPlayerManager,
            EffectsManager& effectsManager, QObject* pParent = nullptr);
    ~ControlApiServer() override;

    bool isListening() const;
    quint16 serverPort() const;

  signals:
    void requestFinished(quint64 token, QJsonObject reply);

  private:
    friend class ControlApiWorker;
    void queueGuiRequest(quint64 token, const QJsonObject& request);
    void queueOwnerThreadSet(quint64 token, const QJsonObject& request);
    bool event(QEvent* pEvent) override;
    QJsonObject handleGuiRequest(const QJsonObject& request) const;
    QJsonObject handleLoad(const QJsonObject& request) const;

    PlayerManager* m_pPlayerManager;
    EffectsManager* m_pEffectsManager{nullptr};
    QThread m_thread;
    ControlApiWorker* m_pWorker;
    bool m_listening{false};
    quint16 m_port{0};
};
