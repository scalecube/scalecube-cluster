package io.scalecube.cluster;

import static io.scalecube.cluster.transport.api.Transport.parseHost;
import static io.scalecube.cluster.transport.api.Transport.parsePort;
import static reactor.core.publisher.Sinks.EmitFailureHandler.busyLooping;

import io.scalecube.cluster.fdetector.FailureDetectorConfig;
import io.scalecube.cluster.fdetector.FailureDetectorImpl;
import io.scalecube.cluster.gossip.GossipConfig;
import io.scalecube.cluster.gossip.GossipProtocolImpl;
import io.scalecube.cluster.membership.MembershipConfig;
import io.scalecube.cluster.membership.MembershipEvent;
import io.scalecube.cluster.membership.MembershipProtocolImpl;
import io.scalecube.cluster.metadata.MetadataCodec;
import io.scalecube.cluster.metadata.MetadataStore;
import io.scalecube.cluster.metadata.MetadataStoreImpl;
import io.scalecube.cluster.transport.api.Message;
import io.scalecube.cluster.transport.api.Transport;
import io.scalecube.cluster.transport.api.TransportConfig;
import io.scalecube.cluster.transport.api.TransportFactory;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

public final class ClusterImpl implements Cluster {

  private static final Logger LOGGER = LoggerFactory.getLogger(Cluster.class);

  private static final Pattern NAMESPACE_PATTERN = Pattern.compile("^(\\w+[\\w\\-./]*\\w)+");

  private static final Set<String> SYSTEM_MESSAGES =
      Collections.unmodifiableSet(
          Stream.of(
                  FailureDetectorImpl.PING,
                  FailureDetectorImpl.PING_REQ,
                  FailureDetectorImpl.PING_ACK,
                  MembershipProtocolImpl.SYNC,
                  MembershipProtocolImpl.SYNC_ACK,
                  GossipProtocolImpl.GOSSIP_REQ,
                  MetadataStoreImpl.GET_METADATA_REQ,
                  MetadataStoreImpl.GET_METADATA_RESP)
              .collect(Collectors.toSet()));

  private static final Set<String> SYSTEM_GOSSIPS =
      Collections.singleton(MembershipProtocolImpl.MEMBERSHIP_GOSSIP);

  private ClusterConfig config;
  private Function<Cluster, ? extends ClusterMessageHandler> handler =
      cluster -> new ClusterMessageHandler() {};

  // Subject
  private final Sinks.Many<MembershipEvent> membershipSink =
      Sinks.many().multicast().directBestEffort();

  // Disposables
  private final Disposable.Composite actionsDisposables = Disposables.composite();

  // Lifecycle
  private final Sinks.One<Void> start = Sinks.one();
  private final Sinks.One<Void> onStart = Sinks.one();
  private final Sinks.One<Void> shutdown = Sinks.one();
  private final Sinks.One<Void> onShutdown = Sinks.one();

  // Cluster components
  private Transport transport;
  private Member localMember;
  private FailureDetectorImpl failureDetector;
  private GossipProtocolImpl gossip;
  private MembershipProtocolImpl membership;
  private MetadataStore metadataStore;
  private Scheduler scheduler;

  public ClusterImpl() {
    this(new ClusterConfig());
  }

  public ClusterImpl(Properties properties) {
    this(new ClusterConfig(properties));
  }

  public ClusterImpl(ClusterConfig config) {
    this.config = Objects.requireNonNull(config);
    initLifecycle();
  }

  private void initLifecycle() {
    start
        .asMono()
        .then(doStart())
        .doOnSuccess(avoid -> onStart.emitEmpty(busyLooping(Duration.ofSeconds(3))))
        .doOnError(th -> onStart.emitError(th, busyLooping(Duration.ofSeconds(3))))
        .subscribe(null, th -> LOGGER.error("[{}][doStart] Exception occurred:", localMember, th));

    shutdown
        .asMono()
        .then(doShutdown())
        .doFinally(s -> onShutdown.emitEmpty(busyLooping(Duration.ofSeconds(3))))
        .subscribe(
            null,
            th ->
                LOGGER.warn("[{}][doShutdown] Exception occurred: {}", localMember, th.toString()));
  }

  public ClusterConfig config() {
    return config;
  }

  public ClusterImpl config(UnaryOperator<ClusterConfig> options) {
    config = Objects.requireNonNull(options.apply(config));
    return this;
  }

  public ClusterImpl transport(UnaryOperator<TransportConfig> options) {
    config.transport(options);
    return this;
  }

  @Override
  public Transport transport() {
    return transport;
  }

  public ClusterImpl transportFactory(Supplier<TransportFactory> supplier) {
    config.transport(opts -> opts.transportFactory(supplier.get()));
    return this;
  }

  public ClusterImpl failureDetector(UnaryOperator<FailureDetectorConfig> options) {
    config.failureDetector(options);
    return this;
  }

  public ClusterImpl gossip(UnaryOperator<GossipConfig> options) {
    config.gossip(options);
    return this;
  }

  public ClusterImpl membership(UnaryOperator<MembershipConfig> options) {
    config.membership(options);
    return this;
  }

  public ClusterImpl handler(Function<Cluster, ClusterMessageHandler> handler) {
    this.handler = Objects.requireNonNull(handler);
    return this;
  }

  /**
   * Starts this instance. See {@link ClusterImpl#doStart()} function.
   *
   * @return mono result
   */
  public Mono<Cluster> start() {
    return Mono.defer(
        () -> {
          start.emitEmpty(busyLooping(Duration.ofSeconds(3)));
          return onStart.asMono().thenReturn(this);
        });
  }

  public Cluster startAwait() {
    return start().block();
  }

  private Mono<Cluster> doStart() {
    return Mono.fromRunnable(this::validateConfiguration).then(Mono.defer(this::doStart0));
  }

  private Mono<Cluster> doStart0() {
    return Transport.bind(config.transportConfig())
        .flatMap(
            boundTransport -> {
              localMember = createLocalMember(boundTransport.address());
              transport = new SenderAwareTransport(boundTransport, localMember.address());

              scheduler = Schedulers.newSingle("sc-cluster-" + localMember.address(), true);

              failureDetector =
                  new FailureDetectorImpl(
                      localMember,
                      transport,
                      membershipSink.asFlux().onBackpressureBuffer(),
                      config.failureDetectorConfig(),
                      scheduler);

              gossip =
                  new GossipProtocolImpl(
                      localMember,
                      transport,
                      membershipSink.asFlux().onBackpressureBuffer(),
                      config.gossipConfig(),
                      scheduler);

              metadataStore =
                  new MetadataStoreImpl(
                      localMember, transport, config.metadata(), config, scheduler);

              membership =
                  new MembershipProtocolImpl(
                      localMember,
                      transport,
                      failureDetector,
                      gossip,
                      metadataStore,
                      config,
                      scheduler);

              actionsDisposables.add(
                  // Retransmit inner membership events to public api layer
                  membership
                      .listen()
                      /*.publishOn(scheduler)*/
                      // Dont uncomment, already beign executed inside scalecube-cluster thread
                      .subscribe(
                          event ->
                              membershipSink.emitNext(event, busyLooping(Duration.ofSeconds(3))),
                          ex -> LOGGER.error("[{}][membership][error] cause:", localMember, ex),
                          () -> membershipSink.emitComplete(busyLooping(Duration.ofSeconds(3)))));

              return Mono.fromRunnable(() -> failureDetector.start())
                  .then(Mono.fromRunnable(() -> gossip.start()))
                  .then(Mono.fromRunnable(() -> metadataStore.start()))
                  .then(Mono.fromRunnable(this::startHandler))
                  .then(membership.start())
                  .then();
            })
        .doOnSubscribe(s -> LOGGER.info("[{}][doStart] Starting, config: {}", localMember, config))
        .doOnSuccess(avoid -> LOGGER.info("[{}][doStart] Started", localMember))
        .thenReturn(this);
  }

  private void validateConfiguration() {
    final MetadataCodec metadataCodec =
        StreamSupport.stream(ServiceLoader.load(MetadataCodec.class).spliterator(), false)
            .findFirst()
            .orElse(null);

    if (metadataCodec == null) {
      Object metadata = config.metadata();
      if (metadata != null && !(metadata instanceof Serializable)) {
        throw new IllegalArgumentException("Invalid cluster config: metadata must be Serializable");
      }
    }

    Objects.requireNonNull(
        config.transportConfig().transportFactory(),
        "Invalid cluster config: transportFactory must be specified");

    Objects.requireNonNull(
        config.transportConfig().messageCodec(),
        "Invalid cluster config: messageCodec must be specified");

    Objects.requireNonNull(
        config.membershipConfig().namespace(),
        "Invalid cluster config: membership namespace must be specified");

    if (!NAMESPACE_PATTERN.matcher(config.membershipConfig().namespace()).matches()) {
      throw new IllegalArgumentException(
          "Invalid cluster config: membership namespace format is invalid");
    }
  }

  private void startHandler() {
    ClusterMessageHandler handler = this.handler.apply(this);
    subscribeHandler("onMessage", listenMessage(), handler::onMessage);
    subscribeHandler("onMembershipEvent", listenMembership(), handler::onMembershipEvent);
    subscribeHandler("onGossip", listenGossip(), handler::onGossip);
  }

  private <T> void subscribeHandler(String name, Flux<T> flux, Consumer<T> consumer) {
    actionsDisposables.add(
        flux.subscribe(
            value -> {
              try {
                consumer.accept(value);
              } catch (Exception ex) {
                LOGGER.error("[{}][{}] Exception occurred:", localMember, name, ex);
              }
            },
            ex -> LOGGER.error("[{}][{}][error] cause:", localMember, name, ex)));
  }

  private Flux<Message> listenMessage() {
    // filter out system messages
    return transport.listen().filter(msg -> !SYSTEM_MESSAGES.contains(msg.qualifier()));
  }

  private Flux<Message> listenGossip() {
    // filter out system gossips
    return gossip.listen().filter(msg -> !SYSTEM_GOSSIPS.contains(msg.qualifier()));
  }

  private Flux<MembershipEvent> listenMembership() {
    // listen on live stream
    return membershipSink.asFlux().onBackpressureBuffer();
  }

  /**
   * Creates and prepares local cluster member. An address of member that's being constructed may be
   * overriden from config variables.
   *
   * @param address transport address
   * @return local cluster member with cluster address and cluster member id
   */
  private Member createLocalMember(String address) {
    final String finalHost =
        Optional.ofNullable(config.externalHost()).orElseGet(() -> parseHost(address));
    final int finalPort =
        Optional.ofNullable(config.externalPort()).orElseGet(() -> parsePort(address));

    final String memberAddress = finalHost + ":" + finalPort;

    return new Member(
        config.memberId() != null ? config.memberId() : UUID.randomUUID().toString(),
        config.memberAlias(),
        memberAddress,
        config.membershipConfig().namespace());
  }

  @Override
  public String address() {
    return member().address();
  }

  @Override
  public Mono<String> spreadGossip(Message message) {
    return gossip.spread(message);
  }

  @Override
  public Collection<Member> members() {
    return membership.members();
  }

  @Override
  public Collection<Member> otherMembers() {
    return membership.otherMembers();
  }

  @Override
  public <T> Optional<T> metadata() {
    return metadataStore.metadata();
  }

  @Override
  public <T> Optional<T> metadata(Member member) {
    if (member().equals(member)) {
      return metadata();
    }
    return metadataStore.metadata(member).map(this::toMetadata);
  }

  @SuppressWarnings("unchecked")
  private <T> T toMetadata(ByteBuffer buffer) {
    return (T) config.metadataCodec().deserialize(buffer);
  }

  @Override
  public Member member() {
    return localMember;
  }

  @Override
  public Optional<Member> memberById(String id) {
    return membership.memberById(id);
  }

  @Override
  public Optional<Member> memberByAddress(String address) {
    return membership.memberByAddress(address);
  }

  @Override
  public <T> Mono<Void> updateMetadata(T metadata) {
    return Mono.fromRunnable(() -> metadataStore.updateMetadata(metadata))
        .then(membership.updateIncarnation())
        .subscribeOn(scheduler);
  }

  @Override
  public void shutdown() {
    shutdown.emitEmpty(busyLooping(Duration.ofSeconds(3)));
  }

  private Mono<Void> doShutdown() {
    return Mono.defer(
        () -> {
          LOGGER.info("[{}][doShutdown] Shutting down", localMember);
          return Flux.concatDelayError(leaveCluster(), dispose(), transport.stop())
              .then()
              .doFinally(s -> scheduler.dispose())
              .doOnSuccess(avoid -> LOGGER.info("[{}][doShutdown] Shutdown", localMember));
        });
  }

  private Mono<Void> leaveCluster() {
    return membership
        .leaveCluster()
        .subscribeOn(scheduler)
        .doOnSubscribe(s -> LOGGER.info("[{}][leaveCluster] Leaving cluster", localMember))
        .doOnSuccess(s -> LOGGER.info("[{}][leaveCluster] Left cluster", localMember))
        .doOnError(
            ex ->
                LOGGER.warn(
                    "[{}][leaveCluster] Exception occurred: {}", localMember, ex.toString()))
        .then();
  }

  private Mono<Void> dispose() {
    return Mono.fromRunnable(
        () -> {
          // Stop accepting requests
          actionsDisposables.dispose();

          // stop algorithms
          metadataStore.stop();
          membership.stop();
          gossip.stop();
          failureDetector.stop();
        });
  }

  @Override
  public Mono<Void> onShutdown() {
    return onShutdown.asMono();
  }

  private static class SenderAwareTransport implements Transport {

    private final Transport transport;
    private final String address;

    private SenderAwareTransport(Transport transport, String address) {
      this.transport = Objects.requireNonNull(transport);
      this.address = Objects.requireNonNull(address);
    }

    @Override
    public String address() {
      return transport.address();
    }

    @Override
    public Mono<Transport> start() {
      return transport.start();
    }

    @Override
    public Mono<Void> stop() {
      return transport.stop();
    }

    @Override
    public boolean isStopped() {
      return transport.isStopped();
    }

    @Override
    public Mono<Void> send(String address, Message message) {
      return Mono.defer(() -> transport.send(address, enhanceWithSender(message)));
    }

    @Override
    public Mono<Message> requestResponse(String address, Message request) {
      return Mono.defer(() -> transport.requestResponse(address, enhanceWithSender(request)));
    }

    @Override
    public Flux<Message> listen() {
      return transport.listen();
    }

    private Message enhanceWithSender(Message message) {
      return Message.with(message).sender(address).build();
    }
  }
}
