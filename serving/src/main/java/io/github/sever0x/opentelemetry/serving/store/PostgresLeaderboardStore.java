package io.github.sever0x.opentelemetry.serving.store;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;

/**
 * Phase-3 read-model on Postgres (DESIGN-phase3-serving §6.2). Two tables, one writer each, joined
 * on read - 20 rows per session, so the join costs nothing and no index beyond the primary keys is
 * needed.
 */
@Repository
@ConditionalOnProperty(name = "serving.store", havingValue = "postgres", matchIfMissing = true)
public class PostgresLeaderboardStore implements LeaderboardStore {

	/**
	 * Monotonic upsert (§3.3). Idempotence alone is not enough: after a rebalance or a restart the
	 * group resumes from the last committed offset, so already-applied position events arrive again
	 * <em>from the past</em>. The trailing {@code WHERE} makes replaying them a no-op, and the table
	 * can never walk backwards in time.
	 *
	 * <p>The rejection is silent by design - zero rows updated, not an error - which is why
	 * {@link #resetSession(long)} exists: a fresh run of the same session is also "from the past".
	 */
	private static final String UPSERT_POSITION = """
			insert into leaderboard (session_key, driver_number, position, event_time)
			values (:sessionKey, :driverNumber, :position, :eventTime)
			on conflict (session_key, driver_number) do update
			   set position   = excluded.position,
			       event_time = excluded.event_time,
			       updated_at = now()
			 where leaderboard.event_time <= excluded.event_time
			""";

	/** No time guard: STATIC records carry no event time of their own and do not change mid-broadcast. */
	private static final String UPSERT_IDENTITY = """
			insert into driver (session_key, driver_number, code, full_name, team_name, team_colour)
			values (:sessionKey, :driverNumber, :code, :fullName, :teamName, :teamColour)
			on conflict (session_key, driver_number) do update
			   set code        = excluded.code,
			       full_name   = excluded.full_name,
			       team_name   = excluded.team_name,
			       team_colour = excluded.team_colour
			""";

	/**
	 * {@code left join} so the roster shows before the timeline reaches a driver's first position
	 * event. The {@code driver_number} tie-break is not cosmetic: positions across drivers are
	 * updated independently, so during an overtake two rows can carry the same value for a moment,
	 * and without a deterministic second key they would swap places between polls.
	 */
	private static final String SNAPSHOT = """
			select d.driver_number, d.code, d.full_name, d.team_name, d.team_colour,
			       l.position, l.event_time
			  from driver d
			  left join leaderboard l
			         on l.session_key = d.session_key
			        and l.driver_number = d.driver_number
			 where d.session_key = :sessionKey
			 order by l.position nulls last, d.driver_number
			""";

	private final JdbcClient jdbcClient;

	public PostgresLeaderboardStore(JdbcClient jdbcClient) {
		this.jdbcClient = jdbcClient;
	}

	@Override
	public void upsertPosition(DriverPosition position) {
		jdbcClient.sql(UPSERT_POSITION)
				.param("sessionKey", position.sessionKey())
				.param("driverNumber", position.driverNumber())
				.param("position", position.position())
				.param("eventTime", Timestamp.from(position.eventTime()))
				.update();
	}

	@Override
	public void upsertIdentity(DriverIdentity identity) {
		jdbcClient.sql(UPSERT_IDENTITY)
				.param("sessionKey", identity.sessionKey())
				.param("driverNumber", identity.driverNumber())
				.param("code", identity.code())
				.param("fullName", identity.fullName())
				.param("teamName", identity.teamName())
				.param("teamColour", identity.teamColour())
				.update();
	}

	@Override
	public List<LeaderboardRow> snapshot(long sessionKey) {
		return jdbcClient.sql(SNAPSHOT)
				.param("sessionKey", sessionKey)
				.query(PostgresLeaderboardStore::toRow)
				.list();
	}

	/**
	 * Drops the whole read-model of one session - roster included, because the broadcast re-sends it
	 * as its opening snapshot. Scoped by {@code session_key} so a reset never touches a session some
	 * other viewer is watching.
	 */
	@Override
	public void resetSession(long sessionKey) {
		jdbcClient.sql("delete from leaderboard where session_key = :sessionKey")
				.param("sessionKey", sessionKey)
				.update();
		jdbcClient.sql("delete from driver where session_key = :sessionKey")
				.param("sessionKey", sessionKey)
				.update();
	}

	private static LeaderboardRow toRow(ResultSet rs, int rowNum) throws SQLException {
		Integer position = rs.getObject("position", Integer.class);
		Timestamp eventTime = rs.getTimestamp("event_time");
		return new LeaderboardRow(
				rs.getInt("driver_number"),
				rs.getString("code"),
				rs.getString("full_name"),
				rs.getString("team_name"),
				rs.getString("team_colour"),
				position,
				eventTime != null ? eventTime.toInstant() : null
		);
	}
}
