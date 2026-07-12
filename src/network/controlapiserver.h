#pragma once

#include <QHash>
#include <QJsonObject>
#include <QObject>
#include <QString>

#include "preferences/usersettings.h"

class QTcpServer;
class QTcpSocket;
class ControlProxy;
class PlayerManager;

/// A localhost-only, line-delimited JSON control surface for external
/// automation (scripts, AI agents, test harnesses). Disabled unless
/// `--control-api-port <port>` is passed on the command line.
///
/// Protocol: one JSON object per line, both directions.
///
/// Requests:
///   {"op":"ping"}
///   {"op":"get","group":"[Channel1]","key":"bpm"}
///   {"op":"set","group":"[Channel1]","key":"play","value":1}
///   {"op":"subscribe","group":"[Channel1]","key":"beat_active"}
///   {"op":"unsubscribe","group":"[Channel1]","key":"beat_active"}
///   {"op":"load","deck":1,"path":"/absolute/file.mp3","play":false}
///
/// Responses carry {"ok":true,...} or {"ok":false,"error":"..."} plus the
/// request's "id" field, if one was sent. Subscribed control changes are
/// pushed as {"event":"change","group":...,"key":...,"value":...}.
///
/// Everything runs on the main thread's event loop: ControlObject get/set is
/// thread-safe anyway, but ControlProxy instances must be created and
/// destroyed on one thread (see ControlProxy docs), and
/// PlayerManager::slotLoadLocationToPlayer expects to run on the main
/// thread. The server binds to 127.0.0.1 only, never a routable interface.
class ControlApiServer : public QObject {
    Q_OBJECT
  public:
    ControlApiServer(quint16 port,
            PlayerManager* pPlayerManager,
            QObject* pParent = nullptr);
    ~ControlApiServer() override;

    bool isListening() const;

  private slots:
    void slotNewConnection();

  private:
    struct Subscription {
        ControlProxy* pProxy{nullptr};
    };

    void handleLine(QTcpSocket* pSocket, const QByteArray& line);
    QJsonObject handleRequest(QTcpSocket* pSocket, const QJsonObject& request);
    QJsonObject handleGet(const QJsonObject& request) const;
    QJsonObject handleSet(const QJsonObject& request) const;
    QJsonObject handleSubscribe(QTcpSocket* pSocket, const QJsonObject& request);
    QJsonObject handleUnsubscribe(QTcpSocket* pSocket, const QJsonObject& request);
    QJsonObject handleLoad(const QJsonObject& request) const;
    void sendJson(QTcpSocket* pSocket, QJsonObject object) const;
    void dropSubscriptions(QTcpSocket* pSocket);

    QTcpServer* m_pServer;
    PlayerManager* m_pPlayerManager;
    // Per-socket subscriptions, keyed by "group,key". The ControlProxy
    // objects are parented to this server but deleted eagerly when a
    // socket unsubscribes or disconnects.
    QHash<QTcpSocket*, QHash<QString, Subscription>> m_subscriptions;
};
