#include "network/controlapiserver.h"

#include <QCoreApplication>
#include <QEvent>
#include <QFileInfo>
#include <QHostAddress>
#include <QJsonArray>
#include <QJsonDocument>
#include <QJsonValue>
#include <QPointer>
#include <QSet>
#include <functional>
#include <memory>
#include <QTcpServer>
#include <QTcpSocket>

#include "control/control.h"
#include "control/controlobject.h"
#include "util/defs.h"
#include "control/controlproxy.h"
#include "effects/effectchain.h"
#include "effects/effectsmanager.h"
#include "effects/effectslot.h"
#include "mixer/playermanager.h"
#include "moc_controlapiserver.cpp"
#include "util/logger.h"
#include "util/parented_ptr.h"

namespace {

const mixxx::Logger kLogger("ControlApiServer");

// FX chains own a GUI-thread -> engine message pipe. Preserve that ownership,
// but prioritize their writes ahead of queued redraw work. ACK only after the
// GUI handler has run, never merely after accepting a queued effect update.
class EffectSetEvent final : public QEvent {
  public:
    static QEvent::Type eventType() {
        static const auto type = static_cast<QEvent::Type>(QEvent::registerEventType());
        return type;
    }
    explicit EffectSetEvent(std::function<void()> task)
            : QEvent(eventType()), run(std::move(task)) {}
    std::function<void()> run;
};

bool isDeckCount(const QString& group, const QString& key) {
    return key == QLatin1String("num_decks") &&
            (group == QLatin1String("[App]") || group == QLatin1String("[Master]"));
}

QString subscriptionKey(const QString& group, const QString& key) {
    return group + QChar(',') + key;
}

QJsonObject errorReply(const QString& message) {
    return QJsonObject{{"ok", false}, {"error", message}};
}

} // namespace

// No Q_OBJECT is needed: connections use typed members/functors. All worker
// resources are created after moveToThread and deleted via QThread::finished.
class ControlApiWorker : public QObject {
  public:
    explicit ControlApiWorker(ControlApiServer* pOwner) : m_pOwner(pOwner) {}
    ~ControlApiWorker() override {
        // Child sockets are destroyed by QObject after derived members. Detach
        // callbacks first so disconnected cannot access a destroyed hash.
        if (m_pServer) {
            for (auto* pSocket : m_pServer->findChildren<QTcpSocket*>()) {
                disconnect(pSocket, nullptr, this, nullptr);
            }
        }
    }
    void initialize(quint16 port);
    bool isListening() const { return m_pServer->isListening(); }
    quint16 serverPort() const { return m_pServer->serverPort(); }
    void finishRequest(quint64 token, QJsonObject reply);
    static QJsonObject applySet(const QJsonObject& request);

  private:
    struct Subscription { ControlProxy* pProxy{nullptr}; };
    struct PendingLoad {
        QPointer<QTcpSocket> socket;
        QJsonObject request;
    };
    void slotNewConnection();
    void drainSocket(QTcpSocket* pSocket);
    void handleLine(QTcpSocket* pSocket, const QByteArray& line);
    QJsonObject handleRequest(QTcpSocket* pSocket, const QJsonObject& request);
    QJsonObject handleGet(const QJsonObject& request) const;
    QJsonObject handleSubscribe(QTcpSocket* pSocket, const QJsonObject& request);
    QJsonObject handleUnsubscribe(QTcpSocket* pSocket, const QJsonObject& request);
    void sendJson(QTcpSocket* pSocket, QJsonObject object) const;
    void dropSubscriptions(QTcpSocket* pSocket);
    ControlApiServer* m_pOwner;
    QTcpServer* m_pServer{nullptr};
    QHash<QTcpSocket*, QHash<QString, Subscription>> m_subscriptions;
    QHash<quint64, PendingLoad> m_pendingLoads;
    QSet<QTcpSocket*> m_pendingSockets;
    quint64 m_nextLoad{0};
};

ControlApiServer::ControlApiServer(quint16 port,
        PlayerManager* pPlayerManager,
        QObject* pParent)
        : QObject(pParent), m_pPlayerManager(pPlayerManager) {
    auto worker = std::make_unique<ControlApiWorker>(this);
    m_pWorker = worker.get();
    worker->moveToThread(&m_thread);
    connect(&m_thread, &QThread::finished, worker.get(), &QObject::deleteLater);
    connect(this, &ControlApiServer::requestFinished,
            worker.get(), &ControlApiWorker::finishRequest);
    worker.release(); // Qt deletes it on its own thread at shutdown.
    m_thread.setObjectName(QStringLiteral("ControlApi"));
    m_thread.start();
    QMetaObject::invokeMethod(m_pWorker, [this, port] {
        m_pWorker->initialize(port);
        m_listening = m_pWorker->isListening();
        m_port = m_pWorker->serverPort();
    }, Qt::BlockingQueuedConnection);
}

ControlApiServer::ControlApiServer(quint16 port, PlayerManager* pPlayerManager,
        EffectsManager& effectsManager, QObject* pParent)
        : ControlApiServer(port, pPlayerManager, pParent) {
    m_pEffectsManager = &effectsManager;
}

ControlApiServer::~ControlApiServer() {
    // Worker never blocks on the GUI (including load), so GUI-thread shutdown
    // cannot deadlock against a load request waiting to run here.
    m_thread.quit();
    m_thread.wait();
}

bool ControlApiServer::isListening() const { return m_listening; }
quint16 ControlApiServer::serverPort() const { return m_port; }

void ControlApiServer::queueGuiRequest(quint64 token, const QJsonObject& request) {
    // Called on worker, but functor is owned/executed by this GUI-thread object.
    // Pending callbacks are removed if the facade is destroyed.
    QMetaObject::invokeMethod(this, [this, token, request] {
        emit requestFinished(token, handleGuiRequest(request));
    }, Qt::QueuedConnection);
}

void ControlApiServer::queueOwnerThreadSet(quint64 token, const QJsonObject& request) {
    auto task = std::make_unique<EffectSetEvent>([this, token, request] {
        emit requestFinished(token, ControlApiWorker::applySet(request));
    });
    QCoreApplication::postEvent(this, task.release(), Qt::HighEventPriority);
}

bool ControlApiServer::event(QEvent* pEvent) {
    if (pEvent->type() == EffectSetEvent::eventType()) {
        static_cast<EffectSetEvent*>(pEvent)->run();
        return true;
    }
    return QObject::event(pEvent);
}

void ControlApiWorker::initialize(quint16 port) {
    m_pServer = make_parented<QTcpServer>(this);
    connect(m_pServer, &QTcpServer::newConnection,
            this, &ControlApiWorker::slotNewConnection);
    if (m_pServer->listen(QHostAddress::LocalHost, port)) {
        kLogger.info() << "dedicated worker listening on 127.0.0.1 port"
                       << m_pServer->serverPort();
    } else {
        kLogger.warning() << "failed to listen on port" << port << ":"
                          << m_pServer->errorString();
    }
}

void ControlApiWorker::finishRequest(quint64 token, QJsonObject reply) {
    const auto pending = m_pendingLoads.take(token);
    if (!pending.socket) {
        return;
    }
    if (pending.request.contains("id")) {
        reply.insert("id", pending.request.value("id"));
    }
    sendJson(pending.socket, reply);
    m_pendingSockets.remove(pending.socket);
    // Keep replies ordered on this connection, without blocking other clients.
    if (pending.socket->state() == QAbstractSocket::ConnectedState) {
        drainSocket(pending.socket);
    }
}

void ControlApiWorker::slotNewConnection() {
    while (QTcpSocket* pSocket = m_pServer->nextPendingConnection()) {
        pSocket->setSocketOption(QAbstractSocket::LowDelayOption, 1);
        kLogger.debug() << "client connected from" << pSocket->peerAddress();
        connect(pSocket, &QTcpSocket::readyRead, this, [this, pSocket] {
            drainSocket(pSocket);
        });
        connect(pSocket, &QTcpSocket::disconnected, this, [this, pSocket] {
            m_pendingSockets.remove(pSocket);
            dropSubscriptions(pSocket);
            pSocket->deleteLater();
        });
    }
}

void ControlApiWorker::drainSocket(QTcpSocket* pSocket) {
    while (!m_pendingSockets.contains(pSocket) && pSocket->canReadLine()) {
        handleLine(pSocket, pSocket->readLine());
    }
}

void ControlApiWorker::handleLine(QTcpSocket* pSocket, const QByteArray& line) {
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
    const QString op = request.value("op").toString();
    const QString group = request.value("group").toString();
    const bool ownerThreadSet = op == QLatin1String("set") &&
            (group.startsWith(QLatin1String("[EffectRack")) ||
                    group.startsWith(QLatin1String("[QuickEffectRack")) ||
                    group.startsWith(QLatin1String("[EqualizerRack")) ||
                    isDeckCount(group, request.value("key").toString()));
    if (op == QLatin1String("load") || op == QLatin1String("select_builtin_effect") ||
            op == QLatin1String("list_builtin_effects") || ownerThreadSet) {
        const quint64 token = ++m_nextLoad;
        m_pendingLoads.insert(token, PendingLoad{pSocket, request});
        m_pendingSockets.insert(pSocket);
        if (ownerThreadSet) {
            m_pOwner->queueOwnerThreadSet(token, request);
        } else {
            m_pOwner->queueGuiRequest(token, request);
        }
        return;
    }
    QJsonObject reply = handleRequest(pSocket, request);
    // Echo the client's correlation id, if any, so concurrent requests can
    // be matched to replies amid pushed "change" events.
    if (request.contains("id")) {
        reply.insert("id", request.value("id"));
    }
    sendJson(pSocket, reply);
}

QJsonObject ControlApiWorker::handleRequest(
        QTcpSocket* pSocket, const QJsonObject& request) {
    const QString op = request.value("op").toString();
    if (op == QLatin1String("ping")) {
        return QJsonObject{{"ok", true}, {"pong", true},
                {"control_api_version", 2}, {"timing_thread", "dedicated"},
                {"owner_thread_deck_count", true}};
    }
    if (op == QLatin1String("list")) {
        const auto group = request.value("group");
        if (!group.isUndefined() && !group.isString()) {
            return errorReply("'group' must be a string");
        }
        const QString filter = group.toString();
        QSet<QString> names;
        for (const auto& key : ControlDoublePrivate::liveKeys()) {
            if (group.isUndefined()) {
                names.insert(key.group);
            } else if (key.group == filter) {
                names.insert(key.item);
            }
        }
        auto sorted = names.values();
        sorted.sort();
        return QJsonObject{{"ok", true},
                {group.isUndefined() ? "groups" : "keys", QJsonArray::fromStringList(sorted)}};
    }
    if (op == QLatin1String("get")) {
        return handleGet(request);
    }
    if (op == QLatin1String("set")) {
        return applySet(request);
    }
    if (op == QLatin1String("subscribe")) {
        return handleSubscribe(pSocket, request);
    }
    if (op == QLatin1String("unsubscribe")) {
        return handleUnsubscribe(pSocket, request);
    }
    return errorReply("unknown op: " + op);
}

QJsonObject ControlApiWorker::handleGet(const QJsonObject& request) const {
    const QString group = request.value("group").toString();
    const QString key = request.value("key").toString();
    const ConfigKey configKey(group, key);
    if (!ControlObject::exists(configKey)) {
        return errorReply("no such control: " + group + "," + key);
    }
    return QJsonObject{{"ok", true}, {"value", ControlObject::get(configKey)}};
}

QJsonObject ControlApiWorker::applySet(const QJsonObject& request) {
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
    if (isDeckCount(group, key)) {
        const int count = value.toInt(-1);
        if (count < 1 || count > kMaxNumberOfDecks || count < ControlObject::get(configKey)) {
            return errorReply("deck count must be a whole number within the supported range and cannot decrease");
        }
        ControlObject::set(configKey, count);
        if (ControlObject::get(configKey) != count) {
            return errorReply("deck count was not applied");
        }
    } else {
        ControlObject::set(configKey, value.toDouble());
    }
    return QJsonObject{{"ok", true}};
}

QJsonObject ControlApiWorker::handleSubscribe(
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

QJsonObject ControlApiWorker::handleUnsubscribe(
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

QJsonObject ControlApiServer::handleGuiRequest(const QJsonObject& request) const {
    const auto op = request.value("op").toString();
    if (op == QLatin1String("load")) {
        return handleLoad(request);
    }
    if (!m_pEffectsManager) {
        return errorReply("no effects manager");
    }
    const auto backend = m_pEffectsManager->getBackendManager();
    if (op == QLatin1String("list_builtin_effects")) {
        QStringList ids;
        for (const auto& manifest : backend->getManifests()) {
            if (manifest && manifest->backendType() == EffectBackendType::BuiltIn) {
                ids.append(manifest->id());
            }
        }
        ids.sort();
        return QJsonObject{{"ok", true}, {"ids", QJsonArray::fromStringList(ids)}};
    }
    const int unit = request.value("unit").toInt(-1);
    const int slot = request.value("slot").toInt(-1);
    const auto chain = m_pEffectsManager->getEffectChain(
            QStringLiteral("[EffectRack1_EffectUnit%1]").arg(unit));
    if (!chain || slot < 1 || slot > chain->getEffectSlots().size()) {
        return errorReply("no such effect unit or slot");
    }
    const auto id = request.value("effect_id").toString();
    for (const auto& manifest : backend->getManifests()) {
        if (!manifest || manifest->backendType() != EffectBackendType::BuiltIn ||
                manifest->id() != id) {
            continue;
        }
        const auto target = chain->getEffectSlot(slot - 1);
        if (target->id() != id || target->backendType() != EffectBackendType::BuiltIn) {
            target->loadEffectWithDefaults(manifest);
        }
        if (target->id() != id || target->backendType() != EffectBackendType::BuiltIn) {
            return errorReply("effect was not loaded");
        }
        return QJsonObject{{"ok", true}, {"effect_id", id}};
    }
    return errorReply("no such built-in effect");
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

void ControlApiWorker::sendJson(QTcpSocket* pSocket, QJsonObject object) const {
    pSocket->write(QJsonDocument(object).toJson(QJsonDocument::Compact) + '\n');
    pSocket->flush();
}

void ControlApiWorker::dropSubscriptions(QTcpSocket* pSocket) {
    for (auto it = m_pendingLoads.begin(); it != m_pendingLoads.end();) {
        if (it->socket == pSocket) { it = m_pendingLoads.erase(it); }
        else { ++it; }
    }
    const auto socketSubscriptions = m_subscriptions.take(pSocket);
    for (const auto& subscription : socketSubscriptions) {
        subscription.pProxy->deleteLater();
    }
}
