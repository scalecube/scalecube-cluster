package io.scalecube.cluster.membership;

import static io.scalecube.cluster.transport.api.Transport.parsePort;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.scalecube.cluster.BaseTest;
import io.scalecube.cluster.ClusterConfig;
import io.scalecube.cluster.Member;
import io.scalecube.cluster.fdetector.FailureDetector;
import io.scalecube.cluster.fdetector.FailureDetectorImpl;
import io.scalecube.cluster.gossip.GossipProtocol;
import io.scalecube.cluster.gossip.GossipProtocolImpl;
import io.scalecube.cluster.membership.MembershipEvent.Type;
import io.scalecube.cluster.metadata.MetadataStore;
import io.scalecube.cluster.metadata.MetadataStoreImpl;
import io.scalecube.cluster.transport.api.Message;
import io.scalecube.cluster.transport.api.Transport;
import io.scalecube.cluster.transport.api.TransportConfig;
import io.scalecube.cluster.utils.NetworkEmulator;
import io.scalecube.cluster.utils.NetworkEmulatorTransport;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

public class MembershipProtocolTest extends BaseTest {

  private static final String NAMESPACE = "ns";
  private static final String FAKE_MEMBER_ID = "fakeMemberId-1";

  public static final Duration TIMEOUT = Duration.ofSeconds(10);

  public static final int TEST_SYNC_INTERVAL = 500;
  public static final int PING_INTERVAL = 200;

  private List<MembershipProtocolImpl> stopables;
  private Scheduler scheduler;

  @BeforeEach
  void setUp() {
    scheduler = Schedulers.newSingle("scheduler", true);
    stopables = new ArrayList<>();
  }

  @AfterEach
  void tearDown() {
    if (stopables != null) {
      for (MembershipProtocolImpl membership : stopables) {
        stop(membership);
      }
    }
    if (scheduler != null) {
      scheduler.dispose();
    }
  }

  @Test
  public void testLeaveCluster() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);

    awaitSeconds(2);

    List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    List<MembershipEvent> cmCEvents = Collections.synchronizedList(new ArrayList<>());

    cmA.listen().filter(event -> !event.isAdded()).subscribe(cmAEvents::add);
    cmC.listen().filter(event -> !event.isAdded()).subscribe(cmCEvents::add);

    try {
      cmB.leaveCluster().block(TIMEOUT);
    } finally {
      stopAll(cmB);
    }

    awaitSeconds(2);
    awaitSuspicion(3);

    assertMemberAndType(cmAEvents.get(0), cmB.member().id(), Type.LEAVING);
    assertMemberAndType(cmAEvents.get(1), cmB.member().id(), Type.REMOVED);
    assertMemberAndType(cmCEvents.get(0), cmB.member().id(), Type.LEAVING);
    assertMemberAndType(cmCEvents.get(1), cmB.member().id(), Type.REMOVED);
  }

  @Test
  public void testLeaveClusterCameBeforeAlive() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final Member anotherMember = new Member("leavingNodeId-1", null, "localhost:9236", NAMESPACE);
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    final MembershipProtocolImpl cmB = createMembership(b, addresses);

    awaitSeconds(2);

    final List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    cmA.listen().subscribe(cmAEvents::add);

    final MembershipRecord leavingRecord =
        new MembershipRecord(anotherMember, MemberStatus.LEAVING, 5);
    final Message leavingMessage =
        Message.builder()
            .qualifier(MembershipProtocolImpl.MEMBERSHIP_GOSSIP)
            .data(leavingRecord)
            .build();

    final GossipProtocol gossipProtocol = getField(cmB, "gossipProtocol");

    gossipProtocol.spread(leavingMessage).block(TIMEOUT);

    final MembershipRecord addedRecord = new MembershipRecord(anotherMember, MemberStatus.ALIVE, 4);
    final Message addedMessage =
        Message.builder()
            .qualifier(MembershipProtocolImpl.MEMBERSHIP_GOSSIP)
            .data(addedRecord)
            .build();

    gossipProtocol.spread(addedMessage).block(TIMEOUT);

    awaitSeconds(1);
    awaitSuspicion(3);

    // LEAVING for unknown member is ignored; ALIVE can't fetch metadata as member is unreachable
    assertTrue(cmAEvents.isEmpty(), "unexpected events: " + cmAEvents);
    assertTrue(membersByStatus(cmA, MemberStatus.LEAVING).isEmpty());
  }

  @Test
  public void testLeavingViaSyncNotReAddedForUnknownMember() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final Member removedMember = new Member("removedNodeId-1", null, "localhost:9236", NAMESPACE);
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    createMembership(b, addresses);

    awaitSeconds(2);

    final List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    cmA.listen().subscribe(cmAEvents::add);

    // Peer that hasn't timed out yet still holds LEAVING of a member A has no record of
    // (already removed, or never seen): A must not store it, nor emit events once timed out
    sendSync(b, a, new MembershipRecord(removedMember, MemberStatus.LEAVING, 5));

    awaitSuspicion(2);

    assertTrue(membersByStatus(cmA, MemberStatus.LEAVING).isEmpty());
    assertTrue(cmAEvents.isEmpty(), "events: " + cmAEvents);
  }

  @Test
  public void testStaleAliveAfterDroppedLeavingIsRejected() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final NetworkEmulatorTransport c = createTransport();
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    final MembershipProtocolImpl cmB = createMembership(b, addresses);
    // Leaver: running and reachable, but unknown to A (not joined yet)
    final Member leaver = createMembership(c, Collections.emptyList()).member();

    awaitSeconds(2);

    final List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    cmA.listen().subscribe(cmAEvents::add);

    final GossipProtocol gossipProtocol = getField(cmB, "gossipProtocol");
    gossipProtocol.spread(membershipGossip(leaver, MemberStatus.LEAVING, 1)).block(TIMEOUT);
    gossipProtocol.spread(membershipGossip(leaver, MemberStatus.ALIVE, 0)).block(TIMEOUT);

    awaitSeconds(2);

    // LEAVING was dropped (unknown member), but it still rejects the older ALIVE
    assertTrue(cmAEvents.isEmpty(), "events: " + cmAEvents);
    assertFalse(cmA.memberById(leaver.id()).isPresent(), "leaver must not be added");
  }

  @Test
  public void testDroppedLeavingRejectsAliveWhoseFetchIsInFlight() throws Exception {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final NetworkEmulatorTransport d = createTransport();
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA =
        createMembership(a, testConfig(addresses).metadataTimeout(5000));
    createMembership(b, addresses);

    // Fake member on d, unknown to A: answers metadata requests once released
    final Member member = new Member(FAKE_MEMBER_ID, null, d.address(), NAMESPACE);
    final var ctor =
        Class.forName("io.scalecube.cluster.metadata.GetMetadataResponse")
            .getDeclaredConstructor(Member.class, ByteBuffer.class);
    ctor.setAccessible(true);
    final var response = ctor.newInstance(member, ByteBuffer.allocate(0));
    final var release = Sinks.<Void>empty();
    final var responded = Sinks.<String>one();
    d.listen()
        .filter(m -> MetadataStoreImpl.GET_METADATA_REQ.equals(m.qualifier()))
        .flatMap(
            req ->
                release
                    .asMono()
                    .then(
                        d.send(
                            req.sender(),
                            Message.withData(response)
                                .qualifier(MetadataStoreImpl.GET_METADATA_RESP)
                                .correlationId(req.correlationId())
                                .build()))
                    .doOnSuccess(v -> responded.tryEmitValue(req.correlationId())))
        .subscribe();

    awaitSeconds(2);

    final List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    cmA.listen().subscribe(cmAEvents::add);

    sendSync(b, a, new MembershipRecord(member, MemberStatus.ALIVE, 0)); // fetch starts, held
    sendSync(b, a, new MembershipRecord(member, MemberStatus.LEAVING, 1)); // dropped mid-fetch
    awaitSeconds(1);

    release.tryEmitEmpty();
    responded.asMono().block(TIMEOUT);
    awaitSeconds(1); // let A process the metadata response

    assertTrue(cmAEvents.isEmpty(), "events: " + cmAEvents);
    assertFalse(cmA.memberById(member.id()).isPresent(), "member must not be added");
  }

  @Test
  public void testRepeatedAliveSharesInFlightMetadataFetch() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final NetworkEmulatorTransport d = createTransport();
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA =
        createMembership(a, testConfig(addresses).metadataTimeout(2000));
    createMembership(b, addresses);

    // Member on d, unknown to A, whose metadata replies to A are dropped for now
    final Member member = new Member(FAKE_MEMBER_ID, null, d.address(), NAMESPACE);
    new MetadataStoreImpl(member, d, null, testConfig(addresses), scheduler).start();
    d.networkEmulator().blockOutbound(a.address());
    final AtomicInteger requests = new AtomicInteger();
    d.listen()
        .filter(m -> MetadataStoreImpl.GET_METADATA_REQ.equals(m.qualifier()))
        .subscribe(m -> requests.incrementAndGet());

    awaitSeconds(2);

    // Gossip and SYNC repeat the record while its fetch is in flight
    final MembershipRecord alive = new MembershipRecord(member, MemberStatus.ALIVE, 0);
    for (int i = 0; i < 5; i++) {
      sendSync(b, a, alive);
    }
    awaitProcessed(b, a);
    awaitSeconds(1); // within metadataTimeout: the first fetch is still in flight

    assertEquals(1, requests.get(), "metadata requests while one is in flight");

    // Once that fetch timed out, the next repeat fetches again
    d.networkEmulator().unblockOutbound(a.address());
    awaitSeconds(2);
    sendSync(b, a, alive);
    awaitSeconds(1);

    assertTrue(cmA.memberById(member.id()).isPresent(), "member must be added");
  }

  @Test
  public void testOlderLeavingDoesNotReplaceNewer() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final NetworkEmulatorTransport c = createTransport();
    final List<String> addresses = Arrays.asList(a.address(), b.address(), c.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    createMembership(b, addresses);
    final Member member = createMembership(c, addresses).member();

    awaitSeconds(2);

    sendSync(b, a, new MembershipRecord(member, MemberStatus.LEAVING, 2));
    sendSync(b, a, new MembershipRecord(member, MemberStatus.LEAVING, 1));

    awaitSeconds(1);

    final Map<String, MembershipRecord> membershipTable = getField(cmA, "membershipTable");
    assertEquals(2, membershipTable.get(member.id()).incarnation());
  }

  @Test
  public void testStaleAliveDoesNotOverwriteLeavingDuringMetadataFetch() throws Exception {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final NetworkEmulatorTransport d = createTransport();
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA =
        createMembership(a, testConfig(addresses).metadataTimeout(5000));
    createMembership(b, addresses);

    // Fake member on d: answers metadata requests once the gate opens, records answers to A
    // (B fetches from d too, once A gossips the member)
    final Member member = new Member(FAKE_MEMBER_ID, null, d.address(), NAMESPACE);
    final var ctor =
        Class.forName("io.scalecube.cluster.metadata.GetMetadataResponse")
            .getDeclaredConstructor(Member.class, ByteBuffer.class);
    ctor.setAccessible(true);
    final var response = ctor.newInstance(member, ByteBuffer.allocate(0));
    final var gate = new AtomicReference<Mono<Void>>(Mono.empty());
    final var responded = Sinks.many().replay().<String>all();
    d.listen()
        .filter(m -> MetadataStoreImpl.GET_METADATA_REQ.equals(m.qualifier()))
        .flatMap(
            req ->
                gate.get()
                    .then(
                        d.send(
                            req.sender(),
                            Message.withData(response)
                                .qualifier(MetadataStoreImpl.GET_METADATA_RESP)
                                .correlationId(req.correlationId())
                                .build()))
                    .doOnSuccess(
                        v -> {
                          if (a.address().equals(req.sender())) {
                            responded.tryEmitNext(req.correlationId());
                          }
                        }))
        .subscribe();

    awaitSeconds(2);

    // A adds the member with ALIVE(0)
    sendSync(b, a, new MembershipRecord(member, MemberStatus.ALIVE, 0));
    responded.asFlux().blockFirst(TIMEOUT);
    awaitProcessed(d, a, cmA);
    assertTrue(cmA.memberById(member.id()).isPresent(), "member must be added");
    final var events = Collections.synchronizedList(new ArrayList<MembershipEvent>());
    cmA.listen().subscribe(events::add);

    // ALIVE(1) starts a fetch that d holds, LEAVING(2) is applied while it's in flight
    final var release = Sinks.<Void>empty();
    gate.set(release.asMono());
    sendSync(b, a, new MembershipRecord(member, MemberStatus.ALIVE, 1));
    sendSync(b, a, new MembershipRecord(member, MemberStatus.LEAVING, 2));
    awaitProcessed(b, a);

    // Fetch completes: the stale ALIVE(1) must not overwrite LEAVING(2)
    release.tryEmitEmpty();
    responded.asFlux().skip(1).blockFirst(TIMEOUT);
    awaitProcessed(d, a, cmA);

    final Map<String, MembershipRecord> membershipTable = getField(cmA, "membershipTable");
    final var record = membershipTable.get(FAKE_MEMBER_ID);
    assertEquals(MemberStatus.LEAVING, record.status());
    assertEquals(2, record.incarnation());
    assertEquals(1, events.size(), "events: " + events);
    assertMemberAndType(events.get(0), FAKE_MEMBER_ID, Type.LEAVING);
  }

  @Test
  public void testLeavingDoesNotFailWhenGossipStopped() throws Exception {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    final Member memberB = createMembership(b, addresses).member();

    awaitSeconds(2);

    // Node A is stopping: its gossip fails pending and new spreads
    BaseTest.<GossipProtocol>getField(cmA, "gossipProtocol").stop();

    final var onLeavingDetected =
        MembershipProtocolImpl.class.getDeclaredMethod(
            "onLeavingDetected", MembershipRecord.class, MembershipRecord.class);
    onLeavingDetected.setAccessible(true);
    final var r0 = new MembershipRecord(memberB, MemberStatus.ALIVE, 0);
    final var r1 = new MembershipRecord(memberB, MemberStatus.LEAVING, 1);

    ((Mono<?>) onLeavingDetected.invoke(cmA, r0, r1)).block(TIMEOUT);
  }

  @Test
  public void testLeaveClusterOnly() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final Member anotherMember = new Member("leavingNodeId-1", null, "localhost:9236", NAMESPACE);
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    final MembershipProtocolImpl cmB = createMembership(b, addresses);

    awaitSeconds(2);

    final List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    cmA.listen().subscribe(cmAEvents::add);

    final MembershipRecord leavingRecord =
        new MembershipRecord(anotherMember, MemberStatus.LEAVING, 5);
    final Message leavingMessage =
        Message.builder()
            .qualifier(MembershipProtocolImpl.MEMBERSHIP_GOSSIP)
            .data(leavingRecord)
            .build();

    final GossipProtocol gossipProtocol = getField(cmB, "gossipProtocol");

    gossipProtocol.spread(leavingMessage).block(TIMEOUT);

    awaitSeconds(1);

    assertTrue(cmAEvents.isEmpty());
  }

  @Test
  public void testLeaveClusterOnSuspectedNode() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final Member anotherMember = new Member("leavingNodeId-1", null, "localhost:9236", NAMESPACE);
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    final MembershipProtocolImpl cmB = createMembership(b, addresses);

    awaitSeconds(2);

    final List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    cmA.listen().subscribe(cmAEvents::add);

    final MembershipRecord suspectedNode =
        new MembershipRecord(anotherMember, MemberStatus.SUSPECT, 5);
    final Message suspectMessage =
        Message.builder()
            .qualifier(MembershipProtocolImpl.MEMBERSHIP_GOSSIP)
            .data(suspectedNode)
            .build();

    final GossipProtocol gossipProtocol = getField(cmB, "gossipProtocol");

    gossipProtocol.spread(suspectMessage).block(TIMEOUT);

    awaitSeconds(3);

    final MembershipRecord leavingRecord =
        new MembershipRecord(anotherMember, MemberStatus.LEAVING, 4);
    final Message leavingMessage =
        Message.builder()
            .qualifier(MembershipProtocolImpl.MEMBERSHIP_GOSSIP)
            .data(leavingRecord)
            .build();

    gossipProtocol.spread(leavingMessage).block(TIMEOUT);

    awaitSeconds(2);
    awaitSuspicion(3);

    assertTrue(cmAEvents.isEmpty());
  }

  @Test
  public void testLeaveClusterOnAliveAndSuspectedNode() {
    final NetworkEmulatorTransport a = createTransport();
    final NetworkEmulatorTransport b = createTransport();
    final List<String> addresses = Arrays.asList(a.address(), b.address());

    final MembershipProtocolImpl cmA = createMembership(a, addresses);
    final MembershipProtocolImpl cmB = createMembership(b, addresses);

    awaitSeconds(3);

    final List<MembershipEvent> cmAEvents = Collections.synchronizedList(new ArrayList<>());
    cmA.listen().filter(event -> !event.isAdded()).subscribe(cmAEvents::add);

    b.networkEmulator().blockAllInbound();
    b.networkEmulator().blockAllOutbound();

    awaitSeconds(TEST_SYNC_INTERVAL * 2 / 1000);

    try {
      b.networkEmulator().unblockAllInbound();
      b.networkEmulator().unblockAllOutbound();

      cmB.leaveCluster().block(TIMEOUT);
    } finally {
      stopAll(cmB);
    }

    awaitSeconds(3);
    awaitSuspicion(3);

    assertMemberAndType(cmAEvents.get(0), cmB.member().id(), Type.LEAVING);
    assertMemberAndType(cmAEvents.get(1), cmB.member().id(), Type.REMOVED);
  }

  @Test
  public void testMemberSyncedBeforeStartIsAddedAfterStart() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address());

    MembershipProtocolImpl cmB = createMembershipWithoutStart(b, testConfig(addresses));
    MembershipProtocolImpl cmA = createMembership(a, addresses);

    // Let syncs from A reach B before B is started
    awaitSeconds(TEST_SYNC_INTERVAL * 2 / 1000);

    List<String> addedOnB = Collections.synchronizedList(new ArrayList<>());
    cmB.listen()
        .filter(MembershipEvent::isAdded)
        .map(event -> event.member().id())
        .subscribe(addedOnB::add);

    cmB.start().block(TIMEOUT);

    awaitUntil(() -> assertTrue(addedOnB.contains(cmA.member().id()))).block(TIMEOUT);
  }

  @Test
  public void testInitialPhaseOk() {
    Transport a = createTransport();
    Transport b = createTransport();
    Transport c = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);

    try {
      awaitSeconds(1);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmA.member(), cmB.member());
      assertNoSuspected(cmC);
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkPartitionDueNoOutboundThenRecover() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);

    awaitSeconds(3);

    // Block traffic
    a.networkEmulator().blockOutbound(addresses);
    b.networkEmulator().blockOutbound(addresses);
    c.networkEmulator().blockOutbound(addresses);

    try {

      awaitSuspicion(addresses.size());

      assertSelfTrusted(cmA);
      assertNoSuspected(cmA);
      assertSelfTrusted(cmB);
      assertNoSuspected(cmB);
      assertSelfTrusted(cmC);
      assertNoSuspected(cmC);

      a.networkEmulator().unblockAllOutbound();
      b.networkEmulator().unblockAllOutbound();
      c.networkEmulator().unblockAllOutbound();

      awaitSeconds(TEST_SYNC_INTERVAL * 2 / 1000);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmA.member(), cmB.member());
      assertNoSuspected(cmC);
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testMemberLostNetworkDueNoOutboundThenRecover() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    List<String> members = Arrays.asList(a.address(), b.address(), c.address());

    MembershipProtocolImpl cmA = createMembership(a, members);
    MembershipProtocolImpl cmB = createMembership(b, members);
    MembershipProtocolImpl cmC = createMembership(c, members);

    try {
      awaitSeconds(1);

      // Check all trusted
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmA.member(), cmB.member());
      assertNoSuspected(cmC);

      // Node b lost network
      b.networkEmulator().blockOutbound(a.address(), c.address());
      a.networkEmulator().blockOutbound(b.address());
      c.networkEmulator().blockOutbound(b.address());

      awaitSeconds(1);

      // Check partition: {b}, {a, c}
      assertTrusted(cmA, cmC.member());
      assertSuspected(cmA, cmB.member());
      assertSelfTrusted(cmB);
      assertSuspected(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmA.member());
      assertSuspected(cmC, cmB.member());

      // Node b recover network
      a.networkEmulator().unblockAllOutbound();
      b.networkEmulator().unblockAllOutbound();
      c.networkEmulator().unblockAllOutbound();

      awaitSeconds(1);

      // Check all trusted again
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmB.member(), cmA.member());
      assertNoSuspected(cmC);
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkPartitionTwiceDueNoOutboundThenRecover() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);

    try {
      awaitSeconds(1);

      // Check all trusted
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmA.member(), cmB.member());
      assertNoSuspected(cmC);

      // Node b lost network
      b.networkEmulator().blockOutbound(a.address(), c.address());
      a.networkEmulator().blockOutbound(b.address());
      c.networkEmulator().blockOutbound(b.address());

      awaitSeconds(1);

      // Check partition: {b}, {a, c}
      assertTrusted(cmA, cmC.member());
      assertSuspected(cmA, cmB.member());
      assertSelfTrusted(cmB);
      assertSuspected(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmA.member());
      assertSuspected(cmC, cmB.member());

      // Node a and c lost network
      a.networkEmulator().blockOutbound(c.address());
      c.networkEmulator().blockOutbound(a.address());

      awaitSeconds(1);

      // Check partition: {a}, {b}, {c}
      assertSelfTrusted(cmA);
      assertSuspected(cmA, cmB.member(), cmC.member());
      assertSelfTrusted(cmB);
      assertSuspected(cmB, cmA.member(), cmC.member());
      assertSelfTrusted(cmC);
      assertSuspected(cmC, cmB.member(), cmA.member());

      // Recover network
      a.networkEmulator().unblockAllOutbound();
      b.networkEmulator().unblockAllOutbound();
      c.networkEmulator().unblockAllOutbound();

      awaitSeconds(1);

      // Check all trusted again
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmB.member(), cmA.member());
      assertNoSuspected(cmC);
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkLostOnAllNodesDueNoOutboundThenRecover() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);

    try {
      awaitSeconds(1);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmB.member(), cmA.member());
      assertNoSuspected(cmC);

      a.networkEmulator().blockOutbound(addresses);
      b.networkEmulator().blockOutbound(addresses);
      c.networkEmulator().blockOutbound(addresses);

      awaitSeconds(1);

      assertSelfTrusted(cmA);
      assertSuspected(cmA, cmB.member(), cmC.member());

      assertSelfTrusted(cmB);
      assertSuspected(cmB, cmA.member(), cmC.member());

      assertSelfTrusted(cmC);
      assertSuspected(cmC, cmB.member(), cmA.member());

      a.networkEmulator().unblockAllOutbound();
      b.networkEmulator().unblockAllOutbound();
      c.networkEmulator().unblockAllOutbound();

      awaitSeconds(1);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);

      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);

      assertTrusted(cmC, cmB.member(), cmA.member());
      assertNoSuspected(cmC);
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testLongNetworkPartitionDueNoOutboundThenRemoved() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    NetworkEmulatorTransport d = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address(), d.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);
    MembershipProtocolImpl cmD = createMembership(d, addresses);

    try {
      awaitSeconds(1);

      assertTrusted(cmA, cmB.member(), cmC.member(), cmD.member());
      assertTrusted(cmB, cmA.member(), cmC.member(), cmD.member());
      assertTrusted(cmC, cmB.member(), cmA.member(), cmD.member());
      assertTrusted(cmD, cmB.member(), cmC.member(), cmA.member());

      a.networkEmulator().blockOutbound(c.address(), d.address());
      b.networkEmulator().blockOutbound(c.address(), d.address());

      c.networkEmulator().blockOutbound(a.address(), b.address());
      d.networkEmulator().blockOutbound(a.address(), b.address());

      awaitSeconds(2);

      assertTrusted(cmA, cmB.member());
      assertSuspected(cmA, cmC.member(), cmD.member());
      assertTrusted(cmB, cmA.member());
      assertSuspected(cmB, cmC.member(), cmD.member());
      assertTrusted(cmC, cmD.member());
      assertSuspected(cmC, cmB.member(), cmA.member());
      assertTrusted(cmD, cmC.member());
      assertSuspected(cmD, cmB.member(), cmA.member());

      awaitSuspicion(addresses.size());

      assertTrusted(cmA, cmB.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmD.member());
      assertNoSuspected(cmC);
      assertTrusted(cmD, cmC.member());
      assertNoSuspected(cmD);
    } finally {
      stopAll(cmA, cmB, cmC, cmD);
    }
  }

  @Test
  public void testRestartStoppedMembers() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    NetworkEmulatorTransport d = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address(), d.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);
    MembershipProtocolImpl cmD = createMembership(d, addresses);

    Transport c_Restarted;
    Transport d_Restarted;

    Flux.merge(
            awaitUntil(() -> assertTrusted(cmA, cmB.member(), cmC.member(), cmD.member())),
            awaitUntil(() -> assertTrusted(cmB, cmA.member(), cmC.member(), cmD.member())),
            awaitUntil(() -> assertTrusted(cmC, cmB.member(), cmA.member(), cmD.member())),
            awaitUntil(() -> assertTrusted(cmD, cmB.member(), cmC.member(), cmA.member())))
        .then()
        .block(TIMEOUT);

    Sinks.Many<MembershipEvent> cmA_RemovedHistory = startRecordingRemoved(cmA);
    Sinks.Many<MembershipEvent> cmB_RemovedHistory = startRecordingRemoved(cmB);

    stop(cmC);
    stop(cmD);

    Flux.merge(
            awaitUntil(() -> assertTrusted(cmA, cmB.member())),
            awaitUntil(() -> assertSuspected(cmA, cmC.member(), cmD.member())),
            awaitUntil(() -> assertTrusted(cmB, cmA.member())),
            awaitUntil(() -> assertSuspected(cmB, cmC.member(), cmD.member())))
        .then()
        .block(TIMEOUT);

    awaitSuspicion(addresses.size());

    Flux.merge(
            awaitUntil(() -> assertTrusted(cmA, cmB.member())),
            awaitUntil(() -> assertNoSuspected(cmA)),
            awaitUntil(() -> assertRemoved(cmA_RemovedHistory, cmC.member(), cmD.member())),
            awaitUntil(() -> assertTrusted(cmB, cmA.member())),
            awaitUntil(() -> assertNoSuspected(cmB)),
            awaitUntil(() -> assertRemoved(cmB_RemovedHistory, cmC.member(), cmD.member())))
        .then()
        .block(TIMEOUT);

    c_Restarted = createTransport();
    d_Restarted = createTransport();
    MembershipProtocolImpl cmC_Restarted = createMembership(c_Restarted, addresses);
    MembershipProtocolImpl cmD_Restarted = createMembership(d_Restarted, addresses);

    Flux.merge(
            awaitUntil(
                () ->
                    assertTrusted(
                        cmC_Restarted, cmA.member(), cmB.member(), cmD_Restarted.member())),
            awaitUntil(() -> assertNoSuspected(cmC_Restarted)),
            awaitUntil(
                () ->
                    assertTrusted(
                        cmD_Restarted, cmA.member(), cmB.member(), cmC_Restarted.member())),
            awaitUntil(() -> assertNoSuspected(cmD_Restarted)),
            awaitUntil(
                () ->
                    assertTrusted(
                        cmA, cmB.member(), cmC_Restarted.member(), cmD_Restarted.member())),
            awaitUntil(() -> assertNoSuspected(cmA)),
            awaitUntil(
                () ->
                    assertTrusted(
                        cmB, cmA.member(), cmC_Restarted.member(), cmD_Restarted.member())),
            awaitUntil(() -> assertNoSuspected(cmB)))
        .then()
        .block(TIMEOUT);
  }

  @Test
  public void testRestartStoppedMembersOnSameAddresses() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    NetworkEmulatorTransport d = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address(), d.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);
    MembershipProtocolImpl cmD = createMembership(d, addresses);

    Transport c_Restarted;
    Transport d_Restarted;
    MembershipProtocolImpl cmC_Restarted = null;
    MembershipProtocolImpl cmD_Restarted = null;

    try {
      awaitSeconds(1);

      assertTrusted(cmA, cmB.member(), cmC.member(), cmD.member());
      assertTrusted(cmB, cmA.member(), cmC.member(), cmD.member());
      assertTrusted(cmC, cmB.member(), cmA.member(), cmD.member());
      assertTrusted(cmD, cmB.member(), cmC.member(), cmA.member());

      Sinks.Many<MembershipEvent> cmA_RemovedHistory = startRecordingRemoved(cmA);
      Sinks.Many<MembershipEvent> cmB_RemovedHistory = startRecordingRemoved(cmB);

      stop(cmC);
      stop(cmD);

      awaitSeconds(1);

      // Verify members C and D were detected as Suspected
      assertTrusted(cmA, cmB.member());
      assertSuspected(cmA, cmC.member(), cmD.member());
      assertTrusted(cmB, cmA.member());
      assertSuspected(cmB, cmC.member(), cmD.member());

      // Restart C and D on same ports
      c_Restarted = createTransport(new TransportConfig().port(parsePort(c.address())));
      d_Restarted = createTransport(new TransportConfig().port(parsePort(d.address())));
      cmC_Restarted = createMembership(c_Restarted, addresses);
      cmD_Restarted = createMembership(d_Restarted, addresses);

      awaitSeconds(3);

      // new C -> A, B, new D
      assertTrusted(cmC_Restarted, cmA.member(), cmB.member(), cmD_Restarted.member());
      assertNoSuspected(cmC_Restarted);
      // new D -> A, B, new C
      assertTrusted(cmD_Restarted, cmA.member(), cmB.member(), cmC_Restarted.member());
      assertNoSuspected(cmD_Restarted);
      // A -> B, new C, new D
      // A -> removed old C, removed old D
      assertTrusted(cmA, cmB.member(), cmC_Restarted.member(), cmD_Restarted.member());
      assertNoSuspected(cmA);
      assertRemoved(cmA_RemovedHistory, cmC.member(), cmD.member());
      // B -> A, new C, new D
      // B -> removed old C, removed old D
      assertTrusted(cmB, cmA.member(), cmC_Restarted.member(), cmD_Restarted.member());
      assertNoSuspected(cmB);
      assertRemoved(cmB_RemovedHistory, cmC.member(), cmD.member());
    } finally {
      stopAll(cmA, cmB, cmC_Restarted, cmD_Restarted);
    }
  }

  @Test
  public void testLimitedSeedMembers() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    NetworkEmulatorTransport d = createTransport();
    NetworkEmulatorTransport e = createTransport();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cmC = createMembership(c, Collections.singletonList(a.address()));
    MembershipProtocolImpl cmD = createMembership(d, Collections.singletonList(b.address()));
    MembershipProtocolImpl cmE = createMembership(e, Collections.singletonList(b.address()));

    try {
      awaitSeconds(3);

      assertTrusted(cmA, cmB.member(), cmC.member(), cmD.member(), cmE.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member(), cmD.member(), cmE.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmB.member(), cmA.member(), cmD.member(), cmE.member());
      assertNoSuspected(cmC);
      assertTrusted(cmD, cmB.member(), cmC.member(), cmA.member(), cmE.member());
      assertNoSuspected(cmD);
      assertTrusted(cmE, cmB.member(), cmC.member(), cmD.member(), cmA.member());
      assertNoSuspected(cmE);
    } finally {
      stopAll(cmA, cmB, cmC, cmD, cmE);
    }
  }

  @Test
  public void testOverrideMemberAddress() throws UnknownHostException {
    String localAddress = InetAddress.getLocalHost().getHostName();

    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    NetworkEmulatorTransport d = createTransport();
    NetworkEmulatorTransport e = createTransport();

    MembershipProtocolImpl cmA =
        createMembership(a, testConfig(Collections.emptyList()).externalHost(localAddress));
    MembershipProtocolImpl cmB =
        createMembership(
            b, testConfig(Collections.singletonList(a.address())).externalHost(localAddress));
    MembershipProtocolImpl cmC =
        createMembership(
            c, testConfig(Collections.singletonList(a.address())).externalHost(localAddress));
    MembershipProtocolImpl cmD =
        createMembership(
            d, testConfig(Collections.singletonList(b.address())).externalHost(localAddress));
    MembershipProtocolImpl cmE =
        createMembership(
            e, testConfig(Collections.singletonList(b.address())).externalHost(localAddress));

    try {
      awaitSeconds(3);

      assertTrusted(cmA, cmB.member(), cmC.member(), cmD.member(), cmE.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member(), cmD.member(), cmE.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmA.member(), cmB.member(), cmD.member(), cmE.member());
      assertNoSuspected(cmC);
      assertTrusted(cmD, cmA.member(), cmB.member(), cmC.member(), cmE.member());
      assertNoSuspected(cmD);
      assertTrusted(cmE, cmA.member(), cmB.member(), cmC.member(), cmD.member());
      assertNoSuspected(cmE);
    } finally {
      stopAll(cmA, cmB, cmC, cmD, cmE);
    }
  }

  @Test
  public void testNodeJoinClusterWithNoInbound() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c_noInbound = createTransport();

    // Block traffic
    c_noInbound.networkEmulator().blockAllInbound();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cm_noInbound =
        createMembership(c_noInbound, Collections.singletonList(a.address()));

    awaitSeconds(3);

    try {
      assertTrusted(cmA, cmB.member());
      assertTrusted(cmB, cmA.member());

      assertSelfTrusted(cm_noInbound);
      assertNoSuspected(cm_noInbound);
    } finally {
      stopAll(cmA, cmB, cm_noInbound);
    }
  }

  @Test
  public void testNodeJoinClusterWithNoInboundThenInboundRecover() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c_noInboundThenInboundOk = createTransport();

    // Block traffic
    c_noInboundThenInboundOk.networkEmulator().blockAllInbound();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cm_noInboundThenInboundOk =
        createMembership(c_noInboundThenInboundOk, Collections.singletonList(a.address()));

    awaitSeconds(3);

    try {
      assertTrusted(cmA, cmB.member());
      assertTrusted(cmB, cmA.member());

      assertSelfTrusted(cm_noInboundThenInboundOk);
      assertNoSuspected(cm_noInboundThenInboundOk);

      // Unblock traffic
      c_noInboundThenInboundOk.networkEmulator().unblockAllInbound();

      awaitSeconds(1);

      // Verify cluster
      assertTrusted(cmA, cmB.member(), cm_noInboundThenInboundOk.member());
      assertTrusted(cmB, cmA.member(), cm_noInboundThenInboundOk.member());
      assertTrusted(cm_noInboundThenInboundOk, cmA.member(), cmB.member());
    } finally {
      stopAll(cmA, cmB, cm_noInboundThenInboundOk);
    }
  }

  @Test
  public void testNetworkPartitionDueNoInboundThenRemoved() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cmC = createMembership(c, Collections.singletonList(a.address()));

    try {
      awaitSeconds(3);
      // prerequisites
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmB.member(), cmA.member());

      Sinks.Many<MembershipEvent> cmA_RemovedHistory = startRecordingRemoved(cmA);
      Sinks.Many<MembershipEvent> cmB_RemovedHistory = startRecordingRemoved(cmB);
      Sinks.Many<MembershipEvent> cmC_RemovedHistory = startRecordingRemoved(cmC);

      // block inbound msgs from all
      c.networkEmulator().blockAllInbound();

      awaitSuspicion(3);

      assertTrusted(cmA, cmB.member());
      assertNoSuspected(cmA);
      assertRemoved(cmA_RemovedHistory, cmC.member());
      assertTrusted(cmB, cmA.member());
      assertNoSuspected(cmB);
      assertRemoved(cmB_RemovedHistory, cmC.member());
      assertSelfTrusted(cmC);
      assertNoSuspected(cmC);
      assertRemoved(cmC_RemovedHistory, cmA.member(), cmB.member());
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkPartitionDueNoInboundUntilRemovedThenInboundRecover() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cmC = createMembership(c, Collections.singletonList(a.address()));

    try {
      awaitSeconds(3);
      // prerequisites
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmB.member(), cmA.member());

      Sinks.Many<MembershipEvent> cmA_RemovedHistory = startRecordingRemoved(cmA);
      Sinks.Many<MembershipEvent> cmB_RemovedHistory = startRecordingRemoved(cmB);
      Sinks.Many<MembershipEvent> cmC_RemovedHistory = startRecordingRemoved(cmC);

      // block inbound msgs from all
      c.networkEmulator().blockAllInbound();

      awaitSuspicion(3);

      assertTrusted(cmA, cmB.member());
      assertNoSuspected(cmA);
      assertRemoved(cmA_RemovedHistory, cmC.member());
      assertTrusted(cmB, cmA.member());
      assertNoSuspected(cmB);
      assertRemoved(cmB_RemovedHistory, cmC.member());
      assertSelfTrusted(cmC);
      assertNoSuspected(cmC);
      assertRemoved(cmC_RemovedHistory, cmA.member(), cmB.member());

      // unblock inbound msgs for all
      c.networkEmulator().unblockAllInbound();

      awaitSeconds(3);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmB.member(), cmA.member());
      assertNoSuspected(cmC);
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkPartitionBetweenTwoMembersDueNoInbound() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cmC = createMembership(c, Collections.singletonList(a.address()));

    try {
      awaitSeconds(3);
      // prerequisites
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmB.member(), cmA.member());

      // block inbound msgs from b
      c.networkEmulator().blockInbound(b.address());

      awaitSuspicion(3);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmB.member(), cmA.member());
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkPartitionBetweenTwoMembersDueNoOutbound() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cmC = createMembership(c, Collections.singletonList(a.address()));

    try {
      awaitSeconds(3);
      // prerequisites
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmB.member(), cmA.member());

      // block outbound msgs from b
      c.networkEmulator().blockOutbound(b.address());

      awaitSuspicion(3);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmA.member(), cmC.member());
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkPartitionBetweenTwoMembersDueNoTrafficAtAll() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();

    MembershipProtocolImpl cmA = createMembership(a, Collections.emptyList());
    MembershipProtocolImpl cmB = createMembership(b, Collections.singletonList(a.address()));
    MembershipProtocolImpl cmC = createMembership(c, Collections.singletonList(a.address()));

    try {
      awaitSeconds(3);
      // prerequisites
      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmB.member(), cmA.member());

      // block all traffic msgs from b
      c.networkEmulator().blockOutbound(b.address());
      c.networkEmulator().blockInbound(b.address());

      awaitSuspicion(3);

      assertTrusted(cmA, cmB.member(), cmC.member());
      assertTrusted(cmB, cmA.member(), cmC.member());
      assertTrusted(cmC, cmA.member(), cmB.member());
    } finally {
      stopAll(cmA, cmB, cmC);
    }
  }

  @Test
  public void testNetworkPartitionManyDueNoInboundThenRemovedThenRecover() {
    NetworkEmulatorTransport a = createTransport();
    NetworkEmulatorTransport b = createTransport();
    NetworkEmulatorTransport c = createTransport();
    NetworkEmulatorTransport d = createTransport();
    List<String> addresses = Arrays.asList(a.address(), b.address(), c.address(), d.address());

    MembershipProtocolImpl cmA = createMembership(a, addresses);
    MembershipProtocolImpl cmB = createMembership(b, addresses);
    MembershipProtocolImpl cmC = createMembership(c, addresses);
    MembershipProtocolImpl cmD = createMembership(d, addresses);

    awaitSeconds(1);

    try {
      // Check all trusted
      assertTrusted(cmA, cmB.member(), cmC.member(), cmD.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member(), cmD.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmA.member(), cmB.member(), cmD.member());
      assertNoSuspected(cmC);
      assertTrusted(cmD, cmA.member(), cmB.member(), cmC.member());
      assertNoSuspected(cmD);

      Sinks.Many<MembershipEvent> cmA_removedHistory = startRecordingRemoved(cmA);
      Sinks.Many<MembershipEvent> cmB_removedHistory = startRecordingRemoved(cmB);
      Sinks.Many<MembershipEvent> cmC_removedHistory = startRecordingRemoved(cmC);
      Sinks.Many<MembershipEvent> cmD_removedHistory = startRecordingRemoved(cmD);

      // Split into several clusters
      Stream.of(a, b, c, d)
          .map(NetworkEmulatorTransport::networkEmulator)
          .forEach(NetworkEmulator::blockAllInbound);

      awaitSeconds(2);

      // Check partition: {a}, {b}, {c}, {d}
      assertSelfTrusted(cmA);
      assertSuspected(cmA, cmB.member(), cmC.member(), cmD.member());
      assertSelfTrusted(cmB);
      assertSuspected(cmB, cmA.member(), cmC.member(), cmD.member());
      assertSelfTrusted(cmC);
      assertSuspected(cmC, cmA.member(), cmB.member(), cmD.member());
      assertSelfTrusted(cmD);
      assertSuspected(cmD, cmA.member(), cmB.member(), cmC.member());

      awaitSuspicion(addresses.size());

      assertRemoved(cmA_removedHistory, cmB.member(), cmC.member(), cmD.member());
      assertRemoved(cmB_removedHistory, cmA.member(), cmC.member(), cmD.member());
      assertRemoved(cmC_removedHistory, cmB.member(), cmA.member(), cmD.member());
      assertRemoved(cmD_removedHistory, cmB.member(), cmA.member(), cmC.member());

      // Recover network
      Stream.of(a, b, c, d)
          .map(NetworkEmulatorTransport::networkEmulator)
          .forEach(NetworkEmulator::unblockAllInbound);

      awaitSeconds(3);

      // Check all trusted
      assertTrusted(cmA, cmB.member(), cmC.member(), cmD.member());
      assertNoSuspected(cmA);
      assertTrusted(cmB, cmA.member(), cmC.member(), cmD.member());
      assertNoSuspected(cmB);
      assertTrusted(cmC, cmA.member(), cmB.member(), cmD.member());
      assertNoSuspected(cmC);
      assertTrusted(cmD, cmA.member(), cmB.member(), cmC.member());
      assertNoSuspected(cmD);
    } finally {
      stopAll(cmA, cmB, cmC, cmD);
    }
  }

  private static ClusterConfig testConfig(List<String> seedAddresses) {
    // Create faster config for local testing
    return new ClusterConfig()
        .membership(opts -> opts.seedMembers(seedAddresses))
        .membership(opts -> opts.syncInterval(TEST_SYNC_INTERVAL))
        .membership(opts -> opts.syncTimeout(100))
        .membership(opts -> opts.namespace(NAMESPACE))
        .failureDetector(opts -> opts.pingInterval(PING_INTERVAL))
        .failureDetector(opts -> opts.pingTimeout(100))
        .metadataTimeout(100);
  }

  private MembershipProtocolImpl createMembership(Transport transport, List<String> seedAddresses) {
    return createMembership(transport, testConfig(seedAddresses));
  }

  private MembershipProtocolImpl createMembership(Transport transport, ClusterConfig config) {
    MembershipProtocolImpl membership = createMembershipWithoutStart(transport, config);

    try {
      membership.start().block(TIMEOUT);
    } catch (Exception ex) {
      throw Exceptions.propagate(ex);
    }

    return membership;
  }

  private MembershipProtocolImpl createMembershipWithoutStart(
      Transport transport, ClusterConfig config) {
    Member localMember = new Member(newMemberId(), null, transport.address(), NAMESPACE);

    Sinks.Many<MembershipEvent> membershipProcessor = Sinks.many().multicast().directBestEffort();

    FailureDetectorImpl failureDetector =
        new FailureDetectorImpl(
            localMember,
            transport,
            membershipProcessor.asFlux().onBackpressureBuffer(),
            config.failureDetectorConfig(),
            scheduler);

    GossipProtocolImpl gossipProtocol =
        new GossipProtocolImpl(
            localMember,
            transport,
            membershipProcessor.asFlux().onBackpressureBuffer(),
            config.gossipConfig(),
            scheduler);

    MetadataStoreImpl metadataStore =
        new MetadataStoreImpl(localMember, transport, null, config, scheduler);

    MembershipProtocolImpl membership =
        new MembershipProtocolImpl(
            localMember,
            transport,
            failureDetector,
            gossipProtocol,
            metadataStore,
            config,
            scheduler);

    membership
        .listen()
        .subscribe(
            membershipProcessor::tryEmitNext,
            membershipProcessor::tryEmitError,
            membershipProcessor::tryEmitComplete);

    try {
      failureDetector.start();
      gossipProtocol.start();
      metadataStore.start();
    } catch (Exception ex) {
      throw Exceptions.propagate(ex);
    }

    stopables.add(membership);
    return membership;
  }

  private static String newMemberId() {
    return Long.toHexString(UUID.randomUUID().getMostSignificantBits() & Long.MAX_VALUE);
  }

  private static void stopAll(MembershipProtocolImpl... memberships) {
    for (MembershipProtocolImpl membership : memberships) {
      stop(membership);
    }
  }

  private static void stop(MembershipProtocolImpl membership) {
    if (membership == null) {
      return;
    }

    BaseTest.<MetadataStore>getField(membership, "metadataStore").stop();
    membership.stop();
    BaseTest.<GossipProtocol>getField(membership, "gossipProtocol").stop();
    BaseTest.<FailureDetector>getField(membership, "failureDetector").stop();
    BaseTest.<Transport>getField(membership, "transport").stop().block();
  }

  private static Mono<Void> awaitUntil(Runnable assertAction) {
    return Mono.<Void>fromRunnable(assertAction)
        .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofMillis(100)));
  }

  private static void assertTrusted(MembershipProtocolImpl membership, Member... expected) {
    List<Member> actual = membersByStatus(membership, MemberStatus.ALIVE);
    List<Member> expectedList = new ArrayList<>(Arrays.asList(expected));
    expectedList.add(membership.member()); // add local since he always trusted (alive)
    assertEquals(
        expectedList.size(),
        actual.size(),
        "Expected "
            + expectedList.size()
            + " trusted members "
            + expectedList
            + ", but actual: "
            + actual);
    for (Member member : expectedList) {
      assertTrue(
          actual.contains(member), "Expected to trust " + member + ", but actual: " + actual);
    }
  }

  private static void assertSuspected(MembershipProtocolImpl membership, Member... expected) {
    List<Member> actual = membersByStatus(membership, MemberStatus.SUSPECT);
    assertEquals(
        expected.length,
        actual.size(),
        "Expected "
            + expected.length
            + " suspect members "
            + Arrays.toString(expected)
            + ", but actual: "
            + actual);
    for (Member member : expected) {
      assertTrue(
          actual.contains(member), "Expected to suspect " + member + ", but actual: " + actual);
    }
  }

  private static void assertRemoved(Sinks.Many<MembershipEvent> recording, Member... expected) {
    List<Member> actual = new ArrayList<>();
    recording.asFlux().map(MembershipEvent::member).subscribe(actual::add);
    assertEquals(
        expected.length,
        actual.size(),
        "Expected "
            + expected.length
            + " removed members "
            + Arrays.toString(expected)
            + ", but actual: "
            + actual);
    for (Member member : expected) {
      assertTrue(
          actual.contains(member), "Expected to be removed " + member + ", but actual: " + actual);
    }
  }

  private static void assertSelfTrusted(MembershipProtocolImpl membership) {
    assertTrusted(membership);
  }

  private static void assertMemberAndType(
      MembershipEvent membershipEvent, String expectedMemberId, MembershipEvent.Type expectedType) {
    assertEquals(expectedMemberId, membershipEvent.member().id());
    assertEquals(expectedType, membershipEvent.type());
  }

  private static void assertNoSuspected(MembershipProtocolImpl membership) {
    assertSuspected(membership);
  }

  private static List<Member> membersByStatus(
      MembershipProtocolImpl membership, MemberStatus status) {
    final Map<String, MembershipRecord> membershipTable =
        BaseTest.getField(membership, "membershipTable");

    final List<MembershipRecord> membershipRecords =
        Collections.unmodifiableList(new ArrayList<>(membershipTable.values()));

    return membershipRecords.stream()
        .filter(member -> member.status() == status)
        .map(MembershipRecord::member)
        .collect(Collectors.toList());
  }

  private static Sinks.Many<MembershipEvent> startRecordingRemoved(
      MembershipProtocolImpl membership) {
    Sinks.Many<MembershipEvent> recording = Sinks.many().replay().all();
    membership
        .listen()
        .filter(MembershipEvent::isRemoved)
        .subscribe(recording::tryEmitNext, recording::tryEmitError, recording::tryEmitComplete);
    return recording;
  }

  private static Message membershipGossip(Member member, MemberStatus status, int incarnation) {
    return Message.builder()
        .qualifier(MembershipProtocolImpl.MEMBERSHIP_GOSSIP)
        .data(new MembershipRecord(member, status, incarnation))
        .build();
  }

  private static void sendSync(Transport from, Transport to, MembershipRecord record) {
    final Message sync =
        Message.withData(new SyncData(Collections.singletonList(record)))
            .qualifier(MembershipProtocolImpl.SYNC)
            .sender(from.address())
            .build();
    from.send(to.address(), sync).block(TIMEOUT);
  }

  // Returns once `to` has processed every message `from` sent before: messages on one connection
  // keep their order, and `to` handles them one at a time, so it answers this SYNC after them
  private static void awaitProcessed(Transport from, Transport to) {
    final Message sync =
        Message.withData(new SyncData(Collections.emptyList()))
            .qualifier(MembershipProtocolImpl.SYNC)
            .correlationId(UUID.randomUUID().toString())
            .sender(from.address())
            .build();
    from.requestResponse(to.address(), sync).block(TIMEOUT);
  }

  // A metadata response is handled in its own task on the scheduler, which may run after the
  // SYNC above. It was queued before the SYNC arrived, so a task queued now runs after it
  private static void awaitProcessed(Transport from, Transport to, MembershipProtocolImpl cm) {
    awaitProcessed(from, to);
    final Scheduler scheduler = getField(cm, "scheduler");
    Mono.empty().subscribeOn(scheduler).block(TIMEOUT);
  }
}
