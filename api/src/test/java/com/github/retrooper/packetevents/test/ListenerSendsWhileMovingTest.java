package com.github.retrooper.packetevents.test;

import com.github.retrooper.packetevents.PacketEvents;
import com.github.retrooper.packetevents.event.PacketListenerAbstract;
import com.github.retrooper.packetevents.event.PacketListenerCommon;
import com.github.retrooper.packetevents.event.PacketSendEvent;
import com.github.retrooper.packetevents.manager.protocol.ProtocolManager;
import com.github.retrooper.packetevents.manager.server.ServerVersion;
import com.github.retrooper.packetevents.netty.buffer.ByteBufHelper;
import com.github.retrooper.packetevents.protocol.ConnectionState;
import com.github.retrooper.packetevents.protocol.packettype.PacketType;
import com.github.retrooper.packetevents.protocol.packettype.PacketTypeCommon;
import com.github.retrooper.packetevents.protocol.player.ClientVersion;
import com.github.retrooper.packetevents.protocol.player.User;
import com.github.retrooper.packetevents.protocol.player.UserProfile;
import com.github.retrooper.packetevents.test.base.BaseDummyAPITest;
import io.github.retrooper.packetevents.injector.SpigotChannelInjector;
import io.github.retrooper.packetevents.injector.SpigotChannelInjector.PreViaState;
import io.github.retrooper.packetevents.injector.connection.PacketHandlerRelocation;
import io.github.retrooper.packetevents.injector.connection.PacketHandlerRelocation.Slot;
import io.github.retrooper.packetevents.manager.server.ServerManagerImpl;
import io.github.retrooper.packetevents.util.SpigotReflectionUtil;
import io.github.retrooper.packetevents.util.viaversion.CustomPipelineUtil;
import io.github.retrooper.packetevents.util.viaversion.ViaVersionUtil;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.MessageToByteEncoder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mockStatic;

// A 26.4+ client on a server without Paper's compression event (Spigot, Paper up to 1.19.3): the server's compression only
// goes in once the client acknowledged ViaVersion's options, so our encoders and Via's all move with the packets after that.
// If a listener sends something during the first one, Via moves before that first packet got to it
class ListenerSendsWhileMovingTest extends BaseDummyAPITest {

    private static final ClientVersion SERVER = ClientVersion.V_1_18_2;
    private static final ClientVersion CLIENT = ClientVersion.V_26_4;

    enum Ping {NONE, SENT, HELD_BACK}

    // Another plugin with its own packetevents, injected before or after us
    enum OtherCopy {NONE, BEFORE_US, AFTER_US}

    // Via holds everything back while the client is in the configuration phase, but it moves for it all the same
    @ParameterizedTest
    @CsvSource({"NONE, NONE", "SENT, NONE", "HELD_BACK, NONE", "NONE, BEFORE_US", "SENT, BEFORE_US", "NONE, AFTER_US", "SENT, AFTER_US"})
    void everyPacketGoesThroughVia(Ping ping, OtherCopy otherCopy) throws Exception {
        PacketEvents.getAPI().load();
        // no server to look these up on
        SpigotReflectionUtil.BYTE_BUF_CLASS = ByteBuf.class;
        SpigotReflectionUtil.BYTE_TO_MESSAGE_DECODER = ByteToMessageDecoder.class;
        SpigotReflectionUtil.MESSAGE_TO_BYTE_ENCODER = MessageToByteEncoder.class;
        CustomPipelineUtil.init();
        ServerManagerImpl manager = (ServerManagerImpl) PacketEvents.getAPI().getServerManager();
        Field serverVersion = ServerManagerImpl.class.getDeclaredField("serverVersion");
        serverVersion.setAccessible(true);
        Object previous = serverVersion.get(manager);
        serverVersion.set(manager, ServerVersion.V_1_18_2);

        EmbeddedChannel channel = new EmbeddedChannel();
        ViaEncoder viaEncoder = new ViaEncoder(ping == Ping.HELD_BACK);
        channel.pipeline().addLast("via-decoder", new ViaDecoder());
        channel.pipeline().addLast("via-encoder", viaEncoder);
        channel.pipeline().addLast("decoder", new ChannelInboundHandlerAdapter());
        channel.pipeline().addLast("encoder", new ChannelOutboundHandlerAdapter());
        User user = new User(channel, ConnectionState.PLAY, CLIENT, new UserProfile(null, null));
        ProtocolManager.USERS.put(channel.pipeline(), user);

        Sent clientVersioned = new Sent(true, null);
        Sent serverVersioned = new Sent(false, ping != Ping.NONE ? channel : null);
        PacketListenerCommon[] listeners = {clientVersioned, serverVersioned};
        PacketEvents.getAPI().getEventManager().registerListeners(listeners);
        try (MockedStatic<ViaVersionUtil> via = mockStatic(ViaVersionUtil.class)) {
            via.when(ViaVersionUtil::getDecoderName).thenReturn("via-decoder");
            via.when(ViaVersionUtil::getEncoderName).thenReturn("via-encoder");
            OtherEncoder other = new OtherEncoder();
            if (otherCopy == OtherCopy.BEFORE_US) channel.pipeline().addBefore("encoder", "other-encoder", other);
            PacketHandlerRelocation.inject(channel, user, Slot.NORMAL, PreViaState.NORMAL);
            if (otherCopy == OtherCopy.AFTER_US) channel.pipeline().addBefore("encoder", "other-encoder", other);
            PacketHandlerRelocation.inject(channel, user, Slot.PRE_VIA, PreViaState.PRE_VIA);
            // what our listener does on Set Compression, then what the server does once Via lets that write complete
            new SpigotChannelInjector().setCompressionEnabled(channel);
            channel.pipeline().addBefore("decoder", "decompress", new Decompressor());
            channel.pipeline().addBefore("encoder", "compress", new Compressor());

            channel.writeOutbound(packet(PacketType.Play.Server.PLAYER_POSITION_AND_LOOK, SERVER));
            channel.writeOutbound(packet(PacketType.Play.Server.UPDATE_HEALTH, SERVER));

            // the ping goes out first, the teleport is still being handled then
            List<PacketTypeCommon> sent = new ArrayList<>(Arrays.asList(PacketType.Play.Server.PLAYER_POSITION_AND_LOOK, PacketType.Play.Server.UPDATE_HEALTH));
            if (ping == Ping.SENT) sent.add(0, PacketType.Play.Server.PING);
            assertEquals(sent, viaEncoder.translated);
            assertEquals(sent, clientVersioned.types);
            // if it's closer to the server it had the teleport before we answered it
            List<PacketTypeCommon> seen = new ArrayList<>(sent);
            if (ping == Ping.SENT && otherCopy == OtherCopy.AFTER_US) Collections.swap(seen, 0, 1);
            assertEquals(otherCopy == OtherCopy.NONE ? Collections.emptyList() : seen, other.types);
            for (PacketTypeCommon type : sent) {
                ByteBuf written = channel.readOutbound();
                assertEquals(0, ByteBufHelper.readVarInt(written), "compressed once, too short to be deflated");
                assertEquals(type, PacketType.Play.Server.getById(CLIENT, ByteBufHelper.readVarInt(written)));
                assertEquals(1337, written.readInt());
                assertEquals(0, written.readableBytes());
                written.release();
            }
            assertNull(channel.readOutbound());

            List<String> order = Arrays.asList("compress", Slot.PRE_VIA.encoderName(), "via-encoder", Slot.NORMAL.encoderName(), "encoder");
            List<String> names = new ArrayList<>(channel.pipeline().names());
            names.retainAll(order);
            assertEquals(order, names);
        } finally {
            PacketEvents.getAPI().getEventManager().unregisterListeners(listeners);
            serverVersion.set(manager, previous);
            ProtocolManager.USERS.remove(channel.pipeline());
            channel.finishAndReleaseAll();
        }
    }

    private static ByteBuf packet(PacketTypeCommon type, ClientVersion version) {
        ByteBuf packet = Unpooled.buffer();
        ByteBufHelper.writeVarInt(packet, type.getId(version));
        return packet.writeInt(1337);
    }

    private static final class Sent extends PacketListenerAbstract {
        private final List<PacketTypeCommon> types = new ArrayList<>();
        private final boolean preVia;
        private final EmbeddedChannel answer;

        private Sent(boolean preVia, EmbeddedChannel answer) {
            this.preVia = preVia;
            this.answer = answer;
        }

        @Override
        public boolean isPreVia() {
            return this.preVia;
        }

        @Override
        public void onPacketSend(PacketSendEvent event) {
            this.types.add(event.getPacketType());
            if (this.answer != null && event.getPacketType() == PacketType.Play.Server.PLAYER_POSITION_AND_LOOK) {
                this.answer.write(packet(PacketType.Play.Server.PING, SERVER));
            }
        }
    }

    // Another copy of packetevents, moves the same way ours does
    private static final class OtherEncoder extends ChannelOutboundHandlerAdapter {
        private final List<PacketTypeCommon> types = new ArrayList<>();
        private boolean handledCompression;

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            ByteBuf packet = (ByteBuf) msg;
            ChannelPipeline pipeline = ctx.pipeline();
            if (!this.handledCompression) {
                this.handledCompression = true;
                packet = (ByteBuf) CustomPipelineUtil.callDecode(pipeline.get("decompress"), ctx, packet).get(0);
                ((ByteBuf) msg).release();
                List<String> names = pipeline.names();
                pipeline.remove("other-encoder");
                pipeline.addAfter(names.indexOf("via-encoder") > names.indexOf("compress") ? "via-encoder" : "compress", "other-encoder", this);
            }
            this.types.add(PacketType.Play.Server.getById(SERVER, ByteBufHelper.readVarInt(packet.duplicate())));
            pipeline.context("other-encoder").write(packet, promise);
        }

        @Override
        public boolean isSharable() {
            return true;
        }
    }

    // BukkitEncodeHandler: if the compressor sits behind it, it decompresses the packet and moves Via's handlers behind the
    // server's before it translates
    private static final class ViaEncoder extends ChannelOutboundHandlerAdapter {
        private final List<PacketTypeCommon> translated = new ArrayList<>();
        private final boolean holdsPingsBack;
        private boolean handledCompression;

        private ViaEncoder(boolean holdsPingsBack) {
            this.holdsPingsBack = holdsPingsBack;
        }

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            ByteBuf packet = (ByteBuf) msg;
            ChannelPipeline pipeline = ctx.pipeline();
            boolean compress = false;
            if (!this.handledCompression && pipeline.get("compress") != null) {
                this.handledCompression = true;
                if (pipeline.names().indexOf("compress") > pipeline.names().indexOf("via-encoder")) {
                    packet = (ByteBuf) CustomPipelineUtil.callDecode(pipeline.get("decompress"), ctx, packet).get(0);
                    ((ByteBuf) msg).release();
                    pipeline.addAfter("compress", "via-encoder", pipeline.remove("via-encoder"));
                    pipeline.addAfter("decompress", "via-decoder", pipeline.remove("via-decoder"));
                    compress = true;
                }
            }

            PacketTypeCommon type = PacketType.Play.Server.getById(SERVER, ByteBufHelper.readVarInt(packet));
            if (this.holdsPingsBack && type == PacketType.Play.Server.PING) {
                packet.release();
                promise.setSuccess();
                return;
            }
            this.translated.add(type);
            ByteBuf translated = Unpooled.buffer();
            if (compress) ByteBufHelper.writeVarInt(translated, 0);
            ByteBufHelper.writeVarInt(translated, type.getId(CLIENT));
            translated.writeBytes(packet);
            packet.release();
            ctx.write(translated, promise);
        }

        @Override
        public boolean isSharable() {
            return true;
        }
    }

    private static final class ViaDecoder extends ChannelInboundHandlerAdapter {
        @Override
        public boolean isSharable() {
            return true;
        }
    }

    private static final class Decompressor extends ByteToMessageDecoder {
        @Override
        protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
            if (!in.isReadable()) return;
            assertEquals(0, ByteBufHelper.readVarInt(in));
            out.add(in.readBytes(in.readableBytes()));
        }
    }

    private static final class Compressor extends MessageToByteEncoder<ByteBuf> {
        @Override
        protected void encode(ChannelHandlerContext ctx, ByteBuf msg, ByteBuf out) {
            ByteBufHelper.writeVarInt(out, 0);
            out.writeBytes(msg);
        }
    }
}
