#include <gtest/gtest.h>

#include <QCoreApplication>
#include <QElapsedTimer>
#include <QHostAddress>
#include <QJsonArray>
#include <QJsonDocument>
#include <QTcpSocket>
#include <memory>

#include "control/controlobject.h"
#include "network/controlapiserver.h"
#include "test/mixxxtest.h"

namespace {

QJsonObject receive(QTcpSocket* pSocket, int timeout = 500) {
    if (!pSocket->canReadLine() && !pSocket->waitForReadyRead(timeout)) {
        return {};
    }
    return QJsonDocument::fromJson(pSocket->readLine()).object();
}

void send(QTcpSocket* pSocket, const QJsonObject& request) {
    pSocket->write(QJsonDocument(request).toJson(QJsonDocument::Compact) + '\n');
    pSocket->flush();
}

class ControlApiServerTest : public MixxxTest {};

TEST_F(ControlApiServerTest, ControlsAndSubscriptionsDoNotNeedGuiEventProcessing) {
    ControlObject value(ConfigKey("[ApiTest]", "value"));
    ControlApiServer server(0, nullptr);
    ASSERT_TRUE(server.isListening());
    QTcpSocket socket;
    socket.connectToHost(QHostAddress::LocalHost, server.serverPort());
    ASSERT_TRUE(socket.waitForConnected(500));
    // Deliberately NEVER process the GUI loop during the following requests.
    // The old main-loop server cannot even answer ping in this condition.
    send(&socket, {{"op", "ping"}, {"id", 7}});
    auto reply = receive(&socket);
    ASSERT_TRUE(reply.value("ok").toBool());
    EXPECT_EQ(reply.value("timing_thread").toString(), "dedicated");
    EXPECT_EQ(reply.value("id").toInt(), 7);
    for (int i = 1; i <= 8; ++i) {
        QElapsedTimer timer;
        timer.start();
        send(&socket, {{"op", "set"}, {"group", "[ApiTest]"}, {"key", "value"},
                              {"value", i / 10.0}, {"id", i}});
        reply = receive(&socket);
        ASSERT_TRUE(reply.value("ok").toBool());
        EXPECT_EQ(reply.value("id").toInt(), i);
        EXPECT_LT(timer.elapsed(), 50);
        EXPECT_DOUBLE_EQ(value.get(), i / 10.0);
    }
    send(&socket, {{"op", "get"}, {"group", "[ApiTest]"}, {"key", "value"}});
    EXPECT_DOUBLE_EQ(receive(&socket).value("value").toDouble(), .8);
    send(&socket, {{"op", "subscribe"}, {"group", "[ApiTest]"}, {"key", "value"}});
    ASSERT_TRUE(receive(&socket).value("ok").toBool());
    value.set(.4);
    reply = receive(&socket);
    EXPECT_EQ(reply.value("event").toString(), "change");
    EXPECT_DOUBLE_EQ(reply.value("value").toDouble(), .4);
    send(&socket, {{"op", "unsubscribe"}, {"group", "[ApiTest]"}, {"key", "value"}});
    EXPECT_TRUE(receive(&socket).value("ok").toBool());
}

TEST_F(ControlApiServerTest, InvalidMixerWritesLeaveDeckLevelsUnchanged) {
    ControlObject deck1(ConfigKey("[ApiTestDeck1]", "volume"));
    ControlObject deck2(ConfigKey("[ApiTestDeck2]", "volume"));
    deck1.set(0.25);
    deck2.set(0.75);
    ControlApiServer server(0, nullptr);
    QTcpSocket socket;
    socket.connectToHost(QHostAddress::LocalHost, server.serverPort());
    ASSERT_TRUE(socket.waitForConnected(500));

    const auto setVolume = [&](const QString& group, QJsonValue value, int id) {
        send(&socket, {{"op", "set"}, {"group", group}, {"key", "volume"},
                              {"value", value}, {"id", id}});
        const auto reply = receive(&socket);
        EXPECT_EQ(reply.value("id").toInt(), id);
        return reply;
    };
    for (const auto& reply : {setVolume("[ApiTestDeck1]", "loud", 1),
                 setVolume("[ApiTestMissingDeck]", 1.0, 2)}) {
        EXPECT_EQ(reply.value("ok"), QJsonValue(false));
        EXPECT_FALSE(reply.value("error").toString().isEmpty());
    }
    EXPECT_DOUBLE_EQ(deck1.get(), 0.25);
    EXPECT_DOUBLE_EQ(deck2.get(), 0.75);
    ASSERT_TRUE(setVolume("[ApiTestDeck2]", 0.5, 3).value("ok").toBool());
    EXPECT_DOUBLE_EQ(deck2.get(), 0.5);
    EXPECT_DOUBLE_EQ(deck1.get(), 0.25);
}

TEST_F(ControlApiServerTest, PendingGuiLoadDoesNotBlockOtherClientsOrShutdown) {
    auto server = std::make_unique<ControlApiServer>(0, nullptr);
    QTcpSocket load, control;
    load.connectToHost(QHostAddress::LocalHost, server->serverPort());
    control.connectToHost(QHostAddress::LocalHost, server->serverPort());
    ASSERT_TRUE(load.waitForConnected(500));
    ASSERT_TRUE(control.waitForConnected(500));
    send(&load, {{"op", "load"}, {"path", "/synthetic/not-a-track"}, {"id", 9}});
    send(&load, {{"op", "ping"}}); // Must not overtake load on same socket.
    EXPECT_FALSE(load.waitForReadyRead(20));
    // Leave GUI load pending. Control service must still answer another client.
    send(&control, {{"op", "ping"}});
    ASSERT_TRUE(receive(&control).value("pong").toBool());
    QElapsedTimer timer;
    timer.start();
    server.reset();
    EXPECT_LT(timer.elapsed(), 500);
    QCoreApplication::processEvents(); // must not call into the deleted server
}

TEST_F(ControlApiServerTest, EffectAckWaitsForOwnerThreadApplication) {
    ControlObject value(ConfigKey("[QuickEffectRack1_[Channel1]]", "super1"));
    ControlApiServer server(0, nullptr);
    QTcpSocket socket;
    socket.connectToHost(QHostAddress::LocalHost, server.serverPort());
    ASSERT_TRUE(socket.waitForConnected(500));
    send(&socket, {{"op", "set"}, {"group", "[QuickEffectRack1_[Channel1]]"},
                          {"key", "super1"}, {"value", .65}, {"id", 99}});
    EXPECT_FALSE(socket.waitForReadyRead(20)); // GUI blocked: NO early ACK.
    EXPECT_DOUBLE_EQ(value.get(), 0.);
    QElapsedTimer timer;
    timer.start();
    while (!socket.canReadLine() && timer.elapsed() < 1000) {
        QCoreApplication::processEvents();
        socket.waitForReadyRead(5);
    }
    auto reply = receive(&socket);
    EXPECT_TRUE(reply.value("ok").toBool());
    EXPECT_EQ(reply.value("id").toInt(), 99);
    EXPECT_DOUBLE_EQ(value.get(), .65);
}

TEST_F(ControlApiServerTest, MixerDiscoveryAndOwnerThreadWrites) {
    ControlObject count(ConfigKey("[App]", "num_decks"));
    count.addAlias(ConfigKey("[Master]", "num_decks"));
    count.set(2);
    ControlObject high(ConfigKey("[EqualizerRack1_[Channel4]_Effect1]", "parameter3"));
    ControlApiServer server(0, nullptr);
    QTcpSocket socket;
    socket.connectToHost(QHostAddress::LocalHost, server.serverPort());
    ASSERT_TRUE(socket.waitForConnected(500));
    send(&socket, {{"op", "list"}, {"group", "[EqualizerRack1_[Channel4]_Effect1]"}});
    const auto listed = receive(&socket);
    EXPECT_TRUE(listed.value("ok").toBool());
    EXPECT_TRUE(listed.value("keys").toArray().contains("parameter3"));

    auto set = [&](const QString& group, const QString& key, double v) {
        send(&socket, {{"op", "set"}, {"group", group}, {"key", key}, {"value", v}});
        EXPECT_FALSE(socket.waitForReadyRead(20));
        QElapsedTimer timer;
        timer.start();
        while (!socket.canReadLine() && timer.elapsed() < 1000) {
            QCoreApplication::processEvents();
            socket.waitForReadyRead(5);
        }
        return receive(&socket).value("ok").toBool();
    };
    EXPECT_TRUE(set("[App]", "num_decks", 3));
    EXPECT_DOUBLE_EQ(count.get(), 3);
    EXPECT_TRUE(set("[Master]", "num_decks", 4));
    EXPECT_FALSE(set("[App]", "num_decks", 5));
    EXPECT_FALSE(set("[App]", "num_decks", 3.5));
    EXPECT_FALSE(set("[App]", "num_decks", 3));
    EXPECT_DOUBLE_EQ(count.get(), 4);
    EXPECT_TRUE(set("[EqualizerRack1_[Channel4]_Effect1]", "parameter3", 0.75));
    EXPECT_DOUBLE_EQ(high.get(), 0.75);
}

TEST_F(ControlApiServerTest, GuiLoadReplyRetainsCorrelationId) {
    ControlApiServer server(0, nullptr);
    QTcpSocket socket;
    socket.connectToHost(QHostAddress::LocalHost, server.serverPort());
    ASSERT_TRUE(socket.waitForConnected(500));
    send(&socket, {{"op", "load"}, {"path", "/synthetic/not-a-track"}, {"id", 42}});
    QElapsedTimer timer;
    timer.start();
    while (!socket.canReadLine() && timer.elapsed() < 1000) {
        QCoreApplication::processEvents();
        socket.waitForReadyRead(5);
    }
    auto reply = receive(&socket);
    EXPECT_EQ(reply.value("id").toInt(), 42);
    EXPECT_FALSE(reply.value("ok").toBool());
    EXPECT_EQ(reply.value("error").toString(), "no player manager");
}

} // namespace
