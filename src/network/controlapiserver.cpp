#include "network/controlapiserver.h"

#include <QFileInfo>
#include <QHostAddress>
#include <QJsonDocument>
#include <QJsonValue>
#include <QTcpServer>
#include <QTcpSocket>

#include "control/controlobject.h"
#include "control/controlproxy.h"
#include "mixer/playermanager.h"
#include "moc_controlapiserver.cpp"
#include "util/logger.h"

namespace {

const mixxx::Logger kLogger("ControlApiServer");

QString subscriptionKey(const QString& group, const QString& key) {
    return group + QChar(',') + key;
}

QJsonObject errorReply(const QString& message) {
    return QJsonObject{{"ok", false}, {"error", message}};
}

} // namespace

ControlApiServer::ControlApiServer(quint16 port,
        PlayerManager* pPlayerManager,
        QObject* pParent)
        : QObject(pParent),
          m_pServer(new QTcpServer(this)),
          m_pPlayerManager(pPlayerManager) {
    connect(m_pServer,
            &QTcpServer::newConnection,
            this,
            &ControlApiServer::slotNewConnection);
    if (m_pServer->listen(QHostAddress::LocalHost, port)) {
        kLogger.info() << "listening on 127.0.0.1 port"
                       << m_pServer->serverPort();
    } else {
        kLogger.warning() << "failed to listen on port" << port << ":"
                          << m_pServer->errorString();
    }
}

ControlApiServer::~ControlApiServer() = default;

bool ControlApiServer::isListening() const {
    return m_pServer->isListening();
}

void ControlApiServer::slotNewConnection() {
    while (QTcpSocket* pSocket = m_pServer->nextPendingConnection()) {
        kLogger.debug() << "client connected from" << pSocket->peerAddress();
        connect(pSocket, &QTcpSocket::readyRead, this, [this, pSocket] {
            while (pSocket->canReadLine()) {
                handleLine(pSocket, pSocket->readLine());
            }
        });
        connect(pSocket, &QTcpSocket::disconnected, this, [this, pSocket] {
            dropSubscriptions(pSocket);
            pSocket->deleteLater();
        });
    }
}

void ControlApiServer::handleLine(QTcpSocket* pSocket, const QByteArray& line) {
    const QByteArray trimmed = line.trimmed();
    if (trimmed.isEmpty()) {
        return;
    }
    QJsonParseError parseError{};
    const QJsonDocument doc = QJsonDocument::fromJson(trimmed, &parseError);
    if (parseError.error != QJsonParseError::NoError || !doc.isObject()) {
        sendJson(pSocket, errorReply("invalid JSON: " + parseError.errorString()));
        return;
    }
    const QJsonObject request = doc.object();
    QJsonObject reply = handleRequest(pSocket, request);
    // Echo the client's correlation id, if any, so concurrent requests can
    // be matched to replies amid pushed "change" events.
    if (request.contains("id")) {
        reply.insert("id", request.value("id"));
    }
    sendJson(pSocket, reply);
}

QJsonObject ControlApiServer::handleRequest(
        QTcpSocket* pSocket, const QJsonObject& request) {
    const QString op = request.value("op").toString();
    if (op == QLatin1String("ping")) {
        return QJsonObject{{"ok", true}, {"pong", true}};
    }
    if (op == QLatin1String("get")) {
        return handleGet(request);
    }
    if (op == QLatin1String("set")) {
        return handleSet(request);
    }
    if (op == QLatin1String("subscribe")) {
        return handleSubscribe(pSocket, request);
    }
    if (op == QLatin1String("unsubscribe")) {
        return handleUnsubscribe(pSocket, request);
    }
    if (op == QLatin1String("load")) {
        return handleLoad(request);
    }
    return errorReply("unknown op: " + op);
}

QJsonObject ControlApiServer::handleGet(const QJsonObject& request) const {
    const QString group = request.value("group").toString();
    const QString key = request.value("key").toString();
    const ConfigKey configKey(group, key);
    if (!ControlObject::exists(configKey)) {
        return errorReply("no such control: " + group + "," + key);
    }
    return QJsonObject{{"ok", true}, {"value", ControlObject::get(configKey)}};
}

QJsonObject ControlApiServer::handleSet(const QJsonObject& request) const {
    const QString group = request.value("group").toString();
    const QString key = request.value("key").toString();
    const QJsonValue value = request.value("value");
    if (!value.isDouble()) {
        return errorReply("'value' must be a number");
    }
    const ConfigKey configKey(group, key);
    if (!ControlObject::exists(configKey)) {
        return errorReply("no such control: " + group + "," + key);
    }
    ControlObject::set(configKey, value.toDouble());
    return QJsonObject{{"ok", true}};
}

QJsonObject ControlApiServer::handleSubscribe(
        QTcpSocket* pSocket, const QJsonObject& request) {
    const QString group = request.value("group").toString();
    const QString key = request.value("key").toString();
    const ConfigKey configKey(group, key);
    if (!ControlObject::exists(configKey)) {
        return errorReply("no such control: " + group + "," + key);
    }
    auto& socketSubscriptions = m_subscriptions[pSocket];
    const QString subKey = subscriptionKey(group, key);
    if (socketSubscriptions.contains(subKey)) {
        return QJsonObject{{"ok", true}, {"already_subscribed", true}};
    }
    auto* pProxy = new ControlProxy(configKey, this);
    pProxy->connectValueChanged(this, [this, pSocket, group, key](double value) {
        sendJson(pSocket,
                QJsonObject{{"event", "change"},
                        {"group", group},
                        {"key", key},
                        {"value", value}});
    });
    socketSubscriptions.insert(subKey, Subscription{pProxy});
    return QJsonObject{{"ok", true}};
}

QJsonObject ControlApiServer::handleUnsubscribe(
        QTcpSocket* pSocket, const QJsonObject& request) {
    const QString group = request.value("group").toString();
    const QString key = request.value("key").toString();
    auto socketIt = m_subscriptions.find(pSocket);
    if (socketIt == m_subscriptions.end()) {
        return errorReply("not subscribed");
    }
    const auto subscription = socketIt->take(subscriptionKey(group, key));
    if (!subscription.pProxy) {
        return errorReply("not subscribed to " + group + "," + key);
    }
    subscription.pProxy->deleteLater();
    return QJsonObject{{"ok", true}};
}

QJsonObject ControlApiServer::handleLoad(const QJsonObject& request) const {
    if (!m_pPlayerManager) {
        return errorReply("no player manager");
    }
    const int deck = request.value("deck").toInt();
    if (deck < 1 || deck > static_cast<int>(m_pPlayerManager->numberOfDecks())) {
        return errorReply(QStringLiteral("deck out of range: %1").arg(deck));
    }
    const QString path = request.value("path").toString();
    if (!QFileInfo::exists(path)) {
        return errorReply("no such file: " + path);
    }
    const bool play = request.value("play").toBool(false);
    m_pPlayerManager->slotLoadLocationToPlayer(
            path, PlayerManager::groupForDeck(deck - 1), play);
    return QJsonObject{{"ok", true}};
}

void ControlApiServer::sendJson(QTcpSocket* pSocket, QJsonObject object) const {
    pSocket->write(QJsonDocument(object).toJson(QJsonDocument::Compact) + '\n');
}

void ControlApiServer::dropSubscriptions(QTcpSocket* pSocket) {
    const auto socketSubscriptions = m_subscriptions.take(pSocket);
    for (const auto& subscription : socketSubscriptions) {
        subscription.pProxy->deleteLater();
    }
}
