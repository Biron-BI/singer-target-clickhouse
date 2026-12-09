@file:Suppress("SqlNoDataSourceInspection")

package com.biron.singerTargetClickhouse

import com.biron.singerTargetClickhouse.utilsTest.createFileWithContent
import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.databind.PropertyNamingStrategies
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.google.common.jimfs.Configuration
import com.google.common.jimfs.Jimfs
import io.github.oshai.kotlinlogging.KotlinLogging
import io.kotest.assertions.nondeterministic.eventually
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.ShouldSpec
import io.kotest.matchers.collections.*
import io.kotest.matchers.paths.shouldExist
import io.kotest.matchers.shouldBe
import io.kotest.matchers.shouldNotBe
import io.kotest.matchers.string.shouldContain
import io.kotest.matchers.string.shouldInclude
import io.kotest.property.Arb
import io.kotest.property.arbitrary.Codepoint
import io.kotest.property.arbitrary.alphanumeric
import io.kotest.property.arbitrary.next
import io.kotest.property.arbitrary.string
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.queryForList
import org.springframework.jdbc.core.queryForObject
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.clickhouse.ClickHouseContainer
import java.io.BufferedWriter
import java.io.InputStream
import java.io.OutputStreamWriter
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import kotlin.io.path.Path
import kotlin.io.path.inputStream
import kotlin.io.path.readLines
import kotlin.time.Duration.Companion.seconds


class StreamPipelineIntegrationTest : ShouldSpec({
	val dataDir = "./src/test/kotlin/${this::class.qualifiedName!!.replace('.', '/')}Results"
	val logger = KotlinLogging.logger {}

	val baseConfig = TestTargetConfig(
		host = "placeholder",
		port = 8123,
		database = "datayse",
		username = "user",
		password = Arb.string(20, Codepoint.alphanumeric()).next(),
	)

	lateinit var container: ClickHouseContainer
	lateinit var jdbcTemplate: JdbcTemplate

	val fs = Jimfs.newFileSystem(Configuration.unix())
	val tmpDir = fs.getPath("/tmp").also { Files.createDirectories(it) }
	val configCounter = AtomicInteger()
	val stateCounter = AtomicInteger()

	beforeSpec {
		container = ClickHouseContainer(CLICKHOUSE_IMAGE).apply {
			withUsername(baseConfig.username)
			withPassword(baseConfig.password)
			withDatabaseName(baseConfig.database)
			start()
		}

		jdbcTemplate = JdbcTemplate(
			DriverManagerDataSource(
				"jdbc:clickhouse://${container.host}:${container.getMappedPort(baseConfig.port)}",
				container.username,
				container.password,
			),
		)
	}

	afterSpec {
		container.stop()
		fs.close()
	}

	beforeEach {
		jdbcTemplate.execute("DROP DATABASE IF EXISTS ${baseConfig.database};")
		jdbcTemplate.execute("CREATE DATABASE ${baseConfig.database};")
	}

	val jsonMapper = jacksonObjectMapper()
		.setSerializationInclusion(JsonInclude.Include.NON_NULL)
		.setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)

	/** For Singer messages built as maps: unlike [jsonMapper], keeps null values. */
	val messageMapper = jacksonObjectMapper()

	fun writeConfig(config: TestTargetConfig): Path =
		fs.createFileWithContent("/tmp/test-config-${configCounter.incrementAndGet()}.json", jsonMapper.writeValueAsString(config))

	fun newStateFile(): Path = tmpDir.resolve("state-${stateCounter.incrementAndGet()}.jsonl")
		.also { Files.createFile(it) }

	/** Parse the JSON config written by tests then override host/port with the live testcontainer. */
	fun toTargetConfig(jsonPath: Path): TargetConfig =
		Files.newBufferedReader(jsonPath, StandardCharsets.UTF_8).use { TargetConfig.fromJson(it) }
			.copy(host = container.host, port = container.getMappedPort(baseConfig.port))

	data class RunResult(val stateFile: Path)

	fun runTarget(
		input: InputStream,
		configFile: Path,
		updateStreams: List<String>,
	): RunResult {
		val cfg = toTargetConfig(configFile)
		val stateFile = newStateFile()
		input.use {
			BufferedWriter(OutputStreamWriter(Files.newOutputStream(stateFile), StandardCharsets.UTF_8)).use { writer ->
				StreamPipeline.forConfig(cfg).run(it, writer, updateStreams)
			}
		}
		return RunResult(stateFile)
	}

	fun runTarget(
		inputFile: String,
		configFile: Path = writeConfig(baseConfig),
		updateStreams: List<String> = emptyList(),
	): RunResult = runTarget(Path(dataDir, inputFile).inputStream(), configFile, updateStreams)

	/** Runs the target on [messages], one JSON message each, serialized here. */
	fun runTargetOn(
		messages: List<Map<String, Any?>>,
		configFile: Path = writeConfig(baseConfig),
		updateStreams: List<String> = emptyList(),
	): RunResult = runTarget(
		messages.joinToString("\n", postfix = "\n") { messageMapper.writeValueAsString(it) }.byteInputStream(),
		configFile,
		updateStreams,
	)

	val db = baseConfig.database

	fun showTables(): List<String> = jdbcTemplate.queryForList<String>("SHOW TABLES FROM $db")

	fun queryRows(sql: String, separator: String = "\t"): List<String> =
		jdbcTemplate.queryForList(sql).map { it.values.joinToString(separator) }

	fun queryCount(table: String): Int =
		jdbcTemplate.queryForObject<Int>("select count(*) from $db.$table")

	/** Rows stored in the active parts, including the ones a lightweight delete only masked. */
	fun rowsOnDisk(table: String): Int =
		jdbcTemplate.queryForObject<Int>("SELECT sum(rows) FROM system.parts WHERE database = '$db' AND table = '$table' AND active")

	fun Any?.asArrayString(): String = when (this) {
		is java.sql.Array -> (array as Array<*>).joinToString(prefix = "[", postfix = "]") { "'$it'" }
		else -> toString()
	}

	context("outputStream") {
		should("should write state to passed outputStream") {
			val result = runTarget("stream_with_state.jsonl")

			result.stateFile.shouldExist()
			result.stateFile.readLines(Charsets.UTF_8).map { it.trimStart('\uFEFF') } shouldBe listOf(
				"""{"bookmarks":{"toto":"tata"},",currently_syncing":"tickets"}""",
				"""{"bookmarks":{},"currently_syncing":null}""",
			)
		}

		should("should commit pending records when a STATE message is received mid-stream") {
			// Verifies STATE forces a mid-stream commit. With batch_size=100 and
			// insert_stream_timeout_sec=180 (auto-end ~175s), a single buffered RECORD would not
			// be flushed by either threshold within the test window — only STATE can land it.
			val cfg = toTargetConfig(
				writeConfig(baseConfig.copy(batchSize = 100, insertStreamTimeoutSec = 180)),
			)

			val schemaJson = jsonMapper.writeValueAsString(
				mapOf(
					"type" to "SCHEMA",
					"stream" to "tickets",
					"schema" to mapOf(
						"properties" to mapOf("id" to mapOf("type" to listOf("integer"))),
						"type" to listOf("null", "object"),
					),
					"key_properties" to listOf("id"),
				),
			)

			fun recordJson(id: Int): String = jsonMapper.writeValueAsString(
				mapOf("type" to "RECORD", "stream" to "tickets", "record" to mapOf("id" to id)),
			)

			val stateJson = jsonMapper.writeValueAsString(
				mapOf("type" to "STATE", "value" to mapOf("bookmark" to "checkpoint-1")),
			)

			val pipedIn = PipedInputStream(64 * 1024)
			val pipedOut = PipedOutputStream(pipedIn)
			val stateFile = newStateFile()
			val output = BufferedWriter(OutputStreamWriter(Files.newOutputStream(stateFile), StandardCharsets.UTF_8))

			runBlocking {
				val job = launch(Dispatchers.IO) {
					try {
						StreamPipeline.forConfig(cfg).run(pipedIn, output)
					} catch (e: Exception) {
						logger.info(e) { "pipeline terminated" }
					}
				}

				try {
					pipedOut.write((schemaJson + "\n").toByteArray(StandardCharsets.UTF_8))
					pipedOut.write((recordJson(101) + "\n").toByteArray(StandardCharsets.UTF_8))
					pipedOut.write((stateJson + "\n").toByteArray(StandardCharsets.UTF_8))
					pipedOut.flush()

					// Row 101 must land before EOF — only the STATE-driven commit can produce this.
					eventually(15.seconds) {
						jdbcTemplate.queryForList("select id from $db.tickets") shouldContainExactly
								listOf(mapOf("id" to 101L))
					}

					pipedOut.write((recordJson(202) + "\n").toByteArray(StandardCharsets.UTF_8))
					pipedOut.flush()
				} finally {
					runCatching { pipedOut.close() }
					job.join()
					runCatching { output.close() }
				}
			}

			jdbcTemplate.queryForList("select id from $db.tickets order by id") shouldContainExactly
					listOf(mapOf("id" to 101L), mapOf("id" to 202L))

			stateFile.readLines(Charsets.UTF_8) shouldBe listOf(
				"""{"bookmark":"checkpoint-1"}""",
			)
		}
	}

	context("Schemas") {
		should("should create schemas") {
			runTarget("stream_1.jsonl")
			showTables().also {
				it shouldHaveSize 21
				it shouldContainAll listOf(
					"ticket_audits",
					"ticket_audits__events__attachments",
					"ticket_audits__metadata__notifications_suppressed_for",
					"tickets",
					"tickets__custom_fields",
				)
			}
		}

		should("should create schema with nullable scalar array") {
			runTarget("stream_schema_array_nullable.jsonl")

			queryRows(
				"""
				SELECT name, type
				FROM system.columns
				WHERE table LIKE 'return_requests_%'
				  AND database = '$db'
				  AND name = 'value'
				""".trimIndent(),
			).joinToString("\n") shouldBe "value\tNullable(String)"
		}

		should("should create schema with nullable scalar array as ClickHouse array") {
			runTarget("stream_schema_with_array.jsonl")
			runTarget("stream_schema_with_array.jsonl")

			queryRows(
				"""
				SELECT name, type
				FROM system.columns
				WHERE database = '$db'
				  AND table = 'query_log'
				""".trimIndent(),
			).take(2) shouldContainExactly listOf(
				"databases\tArray(String)",
				"event_time\tDateTime",
			)

			jdbcTemplate.queryForList("SELECT databases FROM $db.query_log")
				.map { it["databases"].asArrayString() }
				.first() shouldBe "['kento', 'nanami']"
		}

		should("should create schemas which specifies cardinality") {
			runTarget("stream_cardinality.jsonl")

			showTables() shouldContainExactly listOf("users")

			queryRows("SHOW CREATE TABLE $db.users")
				.joinToString("\n") shouldContain "`name` LowCardinality(Nullable(String))"
		}

		should("should create schemas which specifiesPK") {
			runTarget("stream_schema_with_all_pk.jsonl")

			queryRows("describe table $db.tickets__follower_ids").also {
				it[0] shouldInclude "_root_id"
				it[1] shouldInclude "_parent_id"
				it[2] shouldInclude "_level_0_index"
			}
		}

		should("should do nothing if schemas already exists") {
			runTarget("stream_1.jsonl")
			runTarget("stream_1.jsonl")
			showTables() shouldHaveSize 21
		}

		should("should create columns for UUID, Int128, Float32 and custom Decimal(p,d) formats") {
			runTarget("stream_type_formats.jsonl")

			queryRows(
				"""
				SELECT name, type
				FROM system.columns
				WHERE database = '$db'
				  AND table = 'type_zoo'
				  AND name NOT LIKE '\_%'
				ORDER BY name
				""".trimIndent(),
			) shouldContainExactly listOf(
				"big_float\tNullable(Float64)",
				"big_int\tNullable(Int128)",
				"id\tInt64",
				"precise_decimal\tNullable(Decimal(10, 4))",
				"small_float\tNullable(Float32)",
				"small_int\tNullable(Int8)",
				"uuid_col\tNullable(UUID)",
			)

			queryCount("type_zoo") shouldBe 1
		}

		should("should honor a custom subtable_separator config") {
			val cfg = writeConfig(baseConfig.copy(subtableSeparator = "_X_"))
			runTarget("stream_nested_array_additional.jsonl", configFile = cfg)

			showTables() shouldContainExactly listOf("users", "users_X_roles", "users_X_roles_X_scopes")
		}
	}

	context("columns update") {
		should("should create / update / delete columns if schema already exists and new has different columns") {
			runTarget("stream_1.jsonl")
			runTarget("stream_1_modified.jsonl")

			showTables() shouldHaveSize 21

			queryRows(
				"""
				select name, type
				from system.columns
				where table = 'tickets'
				and database = '$db'
				order by name
				""".trimIndent(),
				separator = " ",
			).also {
				it shouldContainAll listOf("organization_id Nullable(String)", "new_requester_id Nullable(Int64)")
				it shouldNotContain "requester_id Nullable(Int64)"
			}
		}

		should("should start by truncating before applying schema update") {
			runTarget("stream_nullable.jsonl")
			runTarget("stream_non_nullable.jsonl")

			queryRows(
				"""
				select name, type
				from system.columns
				where table = 'users'
				and database = '$db'
				order by name
				""".trimIndent(),
				separator = " ",
			) shouldContainExactly listOf("id Int64")
		}

		should("should handle state at the end of the stream + a closing state, launched several times") {
			repeat(10) {
				runTarget("stream_with_state.jsonl")
				runTarget("stream_tiny.jsonl")
			}

			queryRows("select * from $db.tickets", separator = ",").also {
				it shouldHaveSize 3
				it[1] shouldBe "2,59"
			}
		}

		should("should rename tables as dropped when they are no longer active, and exclude dropped and archived") {
			runTarget("stream_1.jsonl")
			runTarget("stream_1_inactive.jsonl")

			showTables().also {
				it shouldHaveSize 21
				it.forEach { table ->
					table.startsWith("_dropped_") shouldBe !table.contains("ticket_audits")
				}
			}

			runTarget("stream_1_inactive.jsonl")
			showTables().also {
				it shouldHaveSize 21
				it.forEach { table ->
					table.startsWith("_dropped_") shouldBe !table.contains("ticket_audits")
					table.startsWith("_dropped__dropped_") shouldBe false
				}
			}

			jdbcTemplate.execute("RENAME TABLE $db._dropped_ticket_metrics TO $db._archived_ticket_metrics")
			runTarget("stream_1_inactive.jsonl")

			showTables().also {
				it shouldHaveSize 21
				it.forEach { table ->
					when {
						table.contains("ticket_audits") -> {
							table.startsWith("_archived_") shouldBe false
							table.startsWith("_dropped_") shouldBe false
						}

						table.contains("ticket_metrics") -> {
							table.startsWith("_archived_") shouldBe true
							table.contains("_dropped_") shouldBe false
						}

						else -> table.startsWith("_dropped_") shouldBe true
					}
					table.startsWith("_dropped__dropped_") shouldBe false
				}
			}
		}

		should("should not rename tables as dropped when they are no longer active if they are registered as extra_active") {
			val config = writeConfig(baseConfig.copy(extraActiveTables = listOf("tickets")))
			runTarget("stream_1.jsonl", configFile = config)
			runTarget("stream_1_inactive.jsonl", configFile = config)

			showTables().also {
				it shouldHaveSize 21
				it.forEach { table ->
					val protected = table.contains("ticket_audits") || table == "tickets"
					table.startsWith("_dropped_") shouldBe !protected
				}
			}
		}

		context("ACTIVE_STREAMS") {
			fun schema(stream: String) = mapOf(
				"type" to "SCHEMA",
				"stream" to stream,
				"schema" to mapOf(
					"type" to listOf("null", "object"),
					"properties" to mapOf(
						"id" to mapOf("type" to listOf("integer")),
						"tags" to mapOf(
							"type" to listOf("null", "array"),
							"items" to mapOf("type" to "object", "properties" to mapOf("name" to mapOf("type" to "string"))),
						),
					),
				),
				"key_properties" to listOf("id"),
			)

			fun record(stream: String, id: Int) =
				mapOf("type" to "RECORD", "stream" to stream, "record" to mapOf("id" to id, "tags" to listOf(mapOf("name" to "t$id"))))

			fun activeStreams(vararg streams: String) = mapOf("type" to "ACTIVE_STREAMS", "streams" to streams.toList())

			should("keep the shortened root and child tables of an active stream with a long name") {
				val longStream = "opportunity_line_item_schedules_" + "x".repeat(40)
				runTargetOn(listOf(schema(longStream), record(longStream, 1), schema("obsolete")))
				val longStreamTables = showTables() - setOf("obsolete", "obsolete__tags")
				longStreamTables.map { it.length } shouldBe listOf(64, 64)

				runTargetOn(listOf(activeStreams(longStream)))

				showTables() shouldContainExactlyInAnyOrder longStreamTables + listOf("_dropped_obsolete", "_dropped_obsolete__tags")
			}

			should("rename back the tables of a stream whose SCHEMA comes after ACTIVE_STREAMS renamed them as dropped") {
				runTargetOn(listOf(schema("tickets"), record("tickets", 1), schema("obsolete")))

				runTargetOn(listOf(activeStreams(), schema("tickets"), record("tickets", 2)))

				showTables() shouldContainExactlyInAnyOrder listOf("tickets", "tickets__tags", "_dropped_obsolete", "_dropped_obsolete__tags")
				queryRows("select id from $db.tickets order by id") shouldBe listOf("1", "2")
				queryRows("select name from $db.tickets__tags order by name") shouldBe listOf("t1", "t2")
			}

			should("keep the tables of a stream that received a SCHEMA in the run, even when ACTIVE_STREAMS does not list it") {
				runTargetOn(listOf(schema("tickets"), schema("obsolete")))

				runTargetOn(listOf(schema("tickets"), record("tickets", 1), activeStreams(), record("tickets", 2)))

				showTables() shouldContainExactlyInAnyOrder listOf("tickets", "tickets__tags", "_dropped_obsolete", "_dropped_obsolete__tags")
				queryRows("select id from $db.tickets order by id") shouldBe listOf("1", "2")
			}
		}

		should("should throw if schema already exists and new has different columns with incompatible type") {
			runTarget("stream_vanilla.jsonl")
			shouldThrow<Exception> { runTarget("stream_vanilla_with_incompatible_update.jsonl") }
		}

		should("should throw if schema has no primary key but has array children") {
			shouldThrow<IllegalStateException> {
				runTarget("stream_with_nested_array_without_root_pk.jsonl")
			}.message shouldContain "array child with no root key properties"
		}

		should("should handle second schema definition by commiting pending changes") {
			runTarget("stream_multiple_schema.jsonl")
			queryCount("tickets") shouldBe 1
		}

		should("should recreate if schemas already exists, new is different but specified to be recreated") {
			runTarget("stream_1.jsonl")
			runTarget("stream_1_modified.jsonl", updateStreams = listOf("tickets"))
			showTables() shouldHaveSize 21
		}

		should("should handle additional nested array") {
			runTarget("stream_nested_array.jsonl")
			runTarget("stream_nested_array_additional.jsonl")

			jdbcTemplate.queryForList("show tables from $db") shouldContainExactly listOf(
				mapOf("name" to "users"),
				mapOf("name" to "users__roles"),
				mapOf("name" to "users__roles__scopes"),
			)
		}
	}

	context("Records") {
		should("should insert simple records") {
			runTarget("stream_short.jsonl")
			jdbcTemplate.queryForList(
				"select brand_id from $db.tickets where assignee_id = 11",
			) shouldContainExactly listOf(mapOf("brand_id" to 22L))
		}

		// Verifies that a batch is committed after insert_stream_timeout_sec when no
		// end-of-stream or state message is received. The input is a PipedInputStream kept
		// open from a coroutine, so EOF doesn't flush the batch before the timeout.
		should("should insert record after some time even if stream isn't ended nor state message were received") {
			val insertTimeoutSec = 8
			val cfg = toTargetConfig(
				writeConfig(baseConfig.copy(batchSize = 10, insertStreamTimeoutSec = insertTimeoutSec)),
			)

			val schemaJson = jsonMapper.writeValueAsString(
				mapOf(
					"type" to "SCHEMA",
					"stream" to "tickets",
					"schema" to mapOf(
						"properties" to mapOf("id" to mapOf("type" to listOf("integer"))),
						"type" to listOf("null", "object"),
					),
					"key_properties" to listOf("id"),
				),
			)
			val recordJson = jsonMapper.writeValueAsString(
				mapOf("type" to "RECORD", "stream" to "tickets", "record" to mapOf("id" to 155)),
			)

			val pipedIn = PipedInputStream(64 * 1024)
			val pipedOut = PipedOutputStream(pipedIn)
			val stateFile = newStateFile()
			val output = BufferedWriter(OutputStreamWriter(Files.newOutputStream(stateFile), StandardCharsets.UTF_8))

			runBlocking {
				val job = launch(Dispatchers.IO) {
					try {
						StreamPipeline.forConfig(cfg).run(pipedIn, output)
					} catch (e: Exception) {
						logger.info(e) { "pipeline terminated" }
					}
				}

				try {
					pipedOut.write((schemaJson + "\n").toByteArray(StandardCharsets.UTF_8))
					pipedOut.write((recordJson + "\n").toByteArray(StandardCharsets.UTF_8))
					pipedOut.flush()

					eventually(20.seconds) {
						jdbcTemplate.queryForMap("EXISTS $db.tickets").values.first() shouldBe 1
					}

					delay(1.seconds)
					jdbcTemplate.queryForList("select id from $db.tickets").shouldBeEmpty()

					eventually((insertTimeoutSec + 10).seconds) {
						jdbcTemplate.queryForList("select id from $db.tickets") shouldContainExactly
								listOf(mapOf("id" to 155L))
					}
				} finally {
					runCatching { pipedOut.close() }
					runCatching { output.close() }
					job.cancel()
				}
			}
		}

		should("should allow reordering of schema") {
			runTarget("stream_short.jsonl")
			runTarget("stream_short_reordered.jsonl")

			jdbcTemplate.queryForList(
				"select brand_id from $db.tickets where assignee_id = 11",
			) shouldContainExactly listOf(mapOf("brand_id" to 22L))
		}

		should("should flatten nested object") {
			runTarget("stream_nested_object.jsonl")
			jdbcTemplate.queryForList(
				"select follower_ids__name from $db.tickets",
			) shouldContainExactly listOf(mapOf("follower_ids__name" to "jack"))
		}

		should("should ingest stream from real data: covidtracker") {
			runTarget("covidtracker.jsonl")
			jdbcTemplate.queryForObject(
				"select sum(total_rows), sum(tables.total_bytes) from system.tables where database = '$db'",
			) { rs, _ -> "${rs.getInt(1)}\t${rs.getInt(2)}" } shouldBe "5789\t1334978"

			runTarget("covidtracker.jsonl")
			jdbcTemplate.queryForObject<Int>("select sum(total_rows) from system.tables where database = '$db'") shouldBe 5789
		}

		should("should ingest stream from real data: clickhouse query log") {
			val totalRowsQuery = "select sum(total_rows) from system.tables where database = '$db'"

			runTarget("clickhouse_query_log.jsonl")
			jdbcTemplate.queryForObject<Int>(totalRowsQuery) shouldBe 1

			runTarget("clickhouse_query_log.jsonl")
			jdbcTemplate.queryForObject<Int>(totalRowsQuery) shouldBe 1

			jdbcTemplate.queryForList("select databases, `Settings.Names` from $db.query_log")
				.map { "${it["databases"].asArrayString()}\t${it["Settings.Names"].asArrayString()}" }
				.first() shouldBe "['system']\t['max_block_size', 'max_query_size', 'join_use_nulls', " +
					"'http_receive_timeout', 'max_expanded_ast_elements', 'max_memory_usage', " +
					"'max_parser_depth', 'lock_acquire_timeout']"
		}

		should("should produce same result from real data whether translate value is effective or not") {
			runTarget("covidtracker.jsonl", configFile = writeConfig(baseConfig.copy(translateValues = false)))
			val sumQuery = "select sum(total_rows), sum(total_bytes) from system.tables where database = '$db'"
			val baseline = jdbcTemplate.queryForList(sumQuery)

			val otherDb = "otherDB"
			jdbcTemplate.execute("CREATE DATABASE IF NOT EXISTS $otherDb;")

			runTarget(
				"covidtracker.jsonl",
				configFile = writeConfig(baseConfig.copy(translateValues = true, database = otherDb)),
			)
			jdbcTemplate.queryForList(sumQuery.replace(db, otherDb)) shouldBe baseline
		}

		should("should handle cleanFirst") {
			runTarget("stream_vanilla.jsonl")
			queryCount("users") shouldBe 4

			runTarget("stream_cleanFirst.jsonl")
			queryCount("users") shouldBe 2
		}

		should("should update schema by creating sub table") {
			runTarget("stream_vanilla.jsonl")
			queryCount("users") shouldBe 4

			runTarget("stream_with_array.jsonl")
			queryCount("users__roles") shouldBe 5
		}

		should("should throw when new pks are added") {
			runTarget("stream_vanilla_with_pks.jsonl")
			queryCount("users") shouldBe 4

			shouldThrow<IllegalStateException> {
				runTarget("stream_vanilla_with_new_pks.jsonl")
			}.message shouldContain "Could not update table because of key properties"
		}

		should("should throw when pks are deleted") {
			runTarget("stream_vanilla_with_pks.jsonl")
			queryCount("users") shouldBe 4

			shouldThrow<IllegalStateException> {
				runTarget("stream_vanilla_with_removed_pks.jsonl")
			}.message shouldContain "Could not update table because of key properties"
		}

		should("should allow pk to be added if stream is in cleanFirst") {
			runTarget("stream_vanilla_with_pks.jsonl")
			queryCount("users") shouldBe 4

			runTarget("stream_vanilla_with_new_pks_and_clean_first.jsonl")
			queryCount("users") shouldBe 4
		}

		should("should handle cleaning column in standard columns") {
			runTarget("stream_vanilla.jsonl")
			queryCount("users") shouldBe 4

			runTarget("stream_cleaningColumn.jsonl")
			queryCount("users") shouldBe 5

			jdbcTemplate.queryForObject<Int>("select id from $db.users where name = 'bill'") shouldBe 7
		}

		should("should handle cleaning column in pk") {
			runTarget("stream_cleaningColumn_pk.jsonl")
			queryRows("select id, name from $db.users") shouldContainExactly
					listOf("5\tbob", "7\tbill", "8\tbill", "9\thelen")

			runTarget("stream_cleaningColumn_pk_2.jsonl")
			queryRows("select id, name from $db.users") shouldContainExactly
					listOf("5\tbob", "9\thelen", "10\tbill")
		}

		should("should remove from disk the rows deleted through the cleaning column, even by a processor replaced by a later SCHEMA") {
			runTarget("stream_cleaningColumn_no_pk.jsonl")
			// Deletes bob, then re-sends the SCHEMA message: the last processor of the stream deleted nothing itself.
			// No record follows that SCHEMA: a bob there would also delete 8 bob, on purpose (see cleaningValuesSeen).
			runTarget("stream_cleaningColumn_no_pk_schema_resent.jsonl")

			queryRows("select id, name from $db.users order by id") shouldContainExactly listOf("6\tjohn", "7\tbill", "8\tbob")
			rowsOnDisk("users") shouldBe 3
		}

		should("should remove from disk the rows deleted by an earlier run that stopped before its end") {
			runTarget("stream_cleaningColumn_no_pk.jsonl")
			// What an aborted run leaves behind: a lightweight delete, and no finalize step to reclaim it.
			jdbcTemplate.execute("DELETE FROM $db.users WHERE name = 'john' SETTINGS lightweight_deletes_sync = 2")
			rowsOnDisk("users") shouldBe 3

			runTarget("stream_cleaningColumn_no_pk_schema_only.jsonl")

			queryRows("select id, name from $db.users order by id") shouldContainExactly listOf("5\tbob", "7\tbill")
			rowsOnDisk("users") shouldBe 2
		}

		should("should leave on disk the deleted rows below deleted_rows_reclaim_ratio") {
			runTarget("stream_cleaningColumn_no_pk_schema_only.jsonl")
			// A single part, so no merge can drop the deleted rows: 4 of its 100 rows are deleted.
			jdbcTemplate.execute("INSERT INTO $db.users SELECT number, 'x' FROM numbers(100)")
			jdbcTemplate.execute("DELETE FROM $db.users WHERE id < 4 SETTINGS lightweight_deletes_sync = 2")

			runTarget("stream_cleaningColumn_no_pk_schema_only.jsonl")
			rowsOnDisk("users") shouldBe 100

			runTarget(
				"stream_cleaningColumn_no_pk_schema_only.jsonl",
				configFile = writeConfig(baseConfig.copy(deletedRowsReclaimRatio = 0.04)),
			)
			rowsOnDisk("users") shouldBe 96
			queryCount("users") shouldBe 96
		}

		should("should handle record when schema specifiesPK") {
			runTarget("stream_short_with_all_pk.jsonl")

			queryRows("describe table $db.tickets__follower_ids").also {
				it[0] shouldInclude "_root_id"
				it[1] shouldInclude "_parent_id"
				it[2] shouldInclude "_level_0_index"
			}

			queryCount("tickets") shouldBe 1
			queryCount("tickets__follower_ids") shouldBe 2
		}

		should("should handle record when schema specifies complex PK") {
			runTarget("stream_short_with_all_pk2.jsonl")

			queryRows("describe table $db.tickets__follower_ids").also {
				it[0] shouldInclude "_root_id"
				it[1] shouldInclude "_parent_id"
				it[2] shouldInclude "name"
				it[3] shouldInclude "_level_0_index"
			}

			queryCount("tickets") shouldBe 1
			queryCount("tickets__follower_ids") shouldBe 2
		}

		should("should handle stream which deletes existing data with one simple pk") {
			runTarget("stream_tiny.jsonl")
			queryRows("select id from $db.tickets") shouldContainExactly listOf("1", "2", "3")

			runTarget("stream_tiny_with_delete.jsonl")
			queryRows("select id from $db.tickets") shouldContainExactly listOf("1", "3")
		}

		should("should handle stream which deletes existing data with multiple pk") {
			runTarget("stream_vanilla_with_pks.jsonl")
			queryRows("select id, name from $db.users", separator = " ") shouldContainExactly
					listOf("1 bill", "2 bill", "3 jack", "4 joe")

			runTarget("stream_vanilla_with_pks_and_deletion.jsonl")
			queryRows("select id, name from $db.users", separator = " ") shouldContainExactly
					listOf("1 bill", "2 bill", "4 joe")
		}

		should("should deduplicate tables when receiving only schema") {
			runTarget("stream_vanilla_with_pks.jsonl")
			queryCount("users") shouldBe 4

			jdbcTemplate.execute("INSERT INTO $db.users VALUES (4, 'joe', 90);")
			queryCount("users") shouldBe 5

			runTarget("stream_vanilla_with_pks_no_records.jsonl")
			queryCount("users") shouldBe 4
		}

		should("should handle DELETED_RECORD whose body contains only PK fields") {
			runTarget("stream_deleted_record_pk_only.jsonl")

			queryRows("select id, name, age from $db.users order by id") shouldContainExactly
					listOf("1\talice\t30", "3\tcarol\t40")
		}

		should("should handle DELETED_RECORD whose string key contains a quote or a backslash") {
			runTarget("stream_deleted_record_string_pk.jsonl")

			queryRows("select code, name from $db.users order by code") shouldContainExactly listOf("plain\tcarol")
		}

		should("should throw when a RECORD arrives before its SCHEMA") {
			shouldThrow<IllegalStateException> {
				runTarget("stream_record_before_schema.jsonl")
			}.message shouldContain "before Schema is defined"
		}

		should("should throw when DELETED_RECORD is sent on a stream without primary keys") {
			shouldThrow<IllegalStateException> {
				runTarget("stream_deleted_record_no_pk.jsonl")
			}.message shouldContain "cannot push deleted record to a stream without pk mapping"
		}
	}

	context("partitioning") {
		val monthly = "toYYYYMM(toDateTime(attributes__timestamp, 'UTC'))"

		fun partitionKeys(database: String = db): List<String> =
			queryRows("SELECT name, partition_key FROM system.tables WHERE database = '$database' ORDER BY name")

		fun timestampColumnType(): String =
			jdbcTemplate.queryForObject<String>(
				"SELECT type FROM system.columns WHERE database = '$db' AND table = 'events' AND name = 'attributes__timestamp'",
			)

		fun activeEventsParts(): Map<String, List<String>> = jdbcTemplate.queryForList(
			"""
			SELECT partition_id, name
			FROM system.parts
			WHERE database = '$db' AND table = 'events' AND active
			ORDER BY partition_id, name
			""".trimIndent(),
		).groupBy({ it["partition_id"].toString() }, { it["name"].toString() })

		fun eventsContent(database: String = db): List<String> =
			queryRows("SELECT id, attributes__name, attributes__timestamp FROM $database.events ORDER BY id") +
					queryRows("SELECT _root_id, value FROM $database.events__tags ORDER BY _root_id, value")

		val contentAfterUpdate = listOf(
			"e1\tsignup\t1704873600",
			"e2\torder v3\t1707552000",
			"e3\trefund\t1710057600",
			"e4\torder v2\t1712736000",
			"e5\tvisit\t1715328000",
			"e6\tvisit\t1706743800",
			"e7\tvisit\t1713600000",
			"e8\tsignup\t1717228800",
			"e1\ta", "e2\tb3", "e2\tc3", "e5\te", "e6\th", "e7\tf", "e8\tg",
		)

		should("should partition the root table as declared by the SCHEMA message and leave child tables unpartitioned") {
			runTarget("stream_partitioned_events.jsonl")

			partitionKeys() shouldContainExactly listOf("events\t$monthly", "events__tags\t")
			timestampColumnType() shouldBe "Int64"
			// 2024-01-31T23:30:00Z: still January in UTC, already February in Europe/Paris
			queryRows("SELECT _partition_id FROM $db.events WHERE id = 'e6'") shouldContainExactly listOf("202401")
		}

		should("should keep tables unpartitioned without partition_by") {
			runTarget("stream_unpartitioned_events.jsonl")

			partitionKeys() shouldContainExactly listOf("events\t", "events__tags\t")
			timestampColumnType() shouldBe "Nullable(Int64)"
		}

		should("should partition by year with the YYYY converter") {
			runTarget("stream_partitioned_events_yearly.jsonl")

			partitionKeys() shouldContainExactly listOf(
				"events\ttoYear(toDateTime(attributes__timestamp, 'UTC'))",
				"events__tags\t",
			)
			activeEventsParts().keys.toList() shouldContainExactly listOf("2024")
		}

		should("should partition by a property named like a ClickHouse value") {
			// ClickHouse would read a bare `true` as a value; it prints the column unquoted in system.tables.
			runTarget("stream_partitioned_logins_true.jsonl")
			runTarget("stream_partitioned_logins_true.jsonl")

			queryRows("SELECT partition_key FROM system.tables WHERE database = '$db' AND name = 'logins'") shouldContainExactly
					listOf("toYYYYMM(toDateTime(true, 'UTC'))")
			queryRows("SELECT id, _partition_id FROM $db.logins ORDER BY id") shouldContainExactly
					listOf("l1\t202401", "l2\t202403")
		}

		should("should partition by Date and DateTime columns, in the server timezone") {
			runTarget("stream_partitioned_dates.jsonl")
			// A second run must recognize the keys it generated.
			runTarget("stream_partitioned_dates.jsonl")

			partitionKeys() shouldContainExactly listOf("days\ttoYear(day)", "visits\ttoYYYYMM(occurred_at)")
			queryRows(
				"SELECT table, name, type FROM system.columns WHERE database = '$db' AND name IN ('day', 'occurred_at') ORDER BY table",
			) shouldContainExactly listOf("days\tday\tDate", "visits\toccurred_at\tDateTime")
			// The test server runs in UTC: 2024-02-01T00:30:00+02:00 is still January there.
			queryRows("SELECT id, name, toString(occurred_at), _partition_id FROM $db.visits ORDER BY id") shouldContainExactly listOf(
				"v1\tfirst v2\t2024-01-10 08:00:00\t202401",
				"v2\tsecond\t2024-01-31 22:30:00\t202401",
				"v3\tthird\t2024-03-05 12:00:00\t202403",
			)
			queryRows("SELECT id, toString(day), _partition_id FROM $db.days ORDER BY id") shouldContainExactly
					listOf("d1\t2023-12-31\t2023", "d2\t2024-01-01\t2024")
		}

		should("should refuse a record without a value for a DateTime partition column") {
			// Unlike an integer, ClickHouse's JSON input refuses null for a non-Nullable Date or DateTime column.
			val error = shouldThrow<IllegalStateException> {
				runTarget("stream_partitioned_visits_null_date_time.jsonl")
			}

			error.message shouldBe "could not save new records"
			generateSequence(error.cause) { it.cause }.mapNotNull { it.message }.joinToString("\n") shouldContain
					"Cannot parse input"
			queryCount("visits") shouldBe 0
		}

		should("should load more than 100 months in a single insert") {
			// ClickHouse refuses by default an insert block spanning more than 100 partitions.
			runTarget("stream_partitioned_events_long_history.jsonl")

			queryCount("events") shouldBe 150
			activeEventsParts().keys shouldHaveSize 150
		}

		should("should deduplicate root and children across runs exactly like an unpartitioned table") {
			val unpartitionedDb = "${db}_unpartitioned"
			jdbcTemplate.execute("DROP DATABASE IF EXISTS $unpartitionedDb")
			jdbcTemplate.execute("CREATE DATABASE $unpartitionedDb")
			val unpartitionedConfig = writeConfig(baseConfig.copy(database = unpartitionedDb))

			try {
				listOf("events.jsonl", "events_update.jsonl", "events_update.jsonl").forEach {
					runTarget("stream_partitioned_$it")
					runTarget("stream_unpartitioned_$it", configFile = unpartitionedConfig)
				}

				eventsContent() shouldContainExactly contentAfterUpdate
				eventsContent(unpartitionedDb) shouldContainExactly contentAfterUpdate
				// The child rows of the replaced versions are deleted, then removed from disk.
				rowsOnDisk("events__tags") shouldBe queryCount("events__tags")
			} finally {
				jdbcTemplate.execute("DROP DATABASE IF EXISTS $unpartitionedDb")
			}
		}

		should("should only rewrite the partitions that received rows") {
			runTarget("stream_partitioned_events.jsonl")
			val before = activeEventsParts()
			before.keys.toList() shouldContainExactly listOf("202401", "202402", "202403", "202404", "202405")
			before.values.forEach { it shouldHaveSize 1 }

			runTarget("stream_partitioned_events_update.jsonl")
			val after = activeEventsParts()

			after.keys.toList() shouldContainExactly before.keys.toList() + "202406"
			after.values.forEach { it shouldHaveSize 1 }
			listOf("202401", "202403", "202405").forEach { after[it] shouldBe before[it] }
			listOf("202402", "202404").forEach { after[it] shouldNotBe before[it] }
		}

		should("should deduplicate a partition left unmerged by an interrupted run") {
			runTarget("stream_partitioned_events.jsonl")
			// What a run that died between its inserts and its OPTIMIZE leaves behind: a duplicate in a partition
			// that the next run does not touch.
			jdbcTemplate.execute(
				"""
				INSERT INTO $db.events (id, attributes__timestamp, attributes__name, _ver)
				VALUES ('e1', 1704873600, 'signup again', 1000)
				""".trimIndent(),
			)
			queryCount("events") shouldBe 7

			runTarget("stream_partitioned_events_schema_only.jsonl")

			queryCount("events") shouldBe 6
			queryRows("SELECT attributes__name FROM $db.events WHERE id = 'e1'") shouldContainExactly listOf("signup again")
		}

		should("should remove from disk the rows deleted through the cleaning column in a partition that received no row") {
			runTarget("stream_partitioned_visits_cleaning.jsonl")
			// Deletes v1 (202401) and v2 (202402), inserts v4 in 202402 only: the end-of-run OPTIMIZE skips 202401.
			runTarget("stream_partitioned_visits_cleaning_2.jsonl")

			queryRows("SELECT id, source FROM $db.visits ORDER BY id") shouldContainExactly listOf("v3\tweb", "v4\tcrm")
			rowsOnDisk("visits") shouldBe 2
		}

		should("should weigh the deleted rows against the whole table, not against the parts holding them") {
			runTarget("stream_partitioned_events.jsonl")
			// Parts of different partitions never merge: 1 deleted row out of the 1 006 of the table, though
			// most of its small 202401 part.
			jdbcTemplate.execute(
				"""
				INSERT INTO $db.events (id, attributes__timestamp, attributes__name, _ver)
				SELECT concat('old', toString(number)), 1673000000, 'old', 1 FROM numbers(1000)
				""".trimIndent(),
			)
			jdbcTemplate.execute("DELETE FROM $db.events WHERE id = 'e1' SETTINGS lightweight_deletes_sync = 2")

			runTarget("stream_partitioned_events_schema_only.jsonl")

			rowsOnDisk("events") shouldBe 1006
			queryCount("events") shouldBe 1005
		}

		should("should store a record without a value for the partition column with timestamp 0, like a missing key value") {
			// ClickHouse's JSON input turns null into the column default for a non-Nullable column,
			// whatever input_format_null_as_default says.
			runTarget("stream_partitioned_events_null_timestamp.jsonl")

			queryRows("SELECT id, attributes__timestamp, _partition_id FROM $db.events") shouldContainExactly
					listOf("e9\t0\t197001")
		}

		should("should ignore partition_by entirely on an existing unpartitioned table") {
			runTarget("stream_unpartitioned_events.jsonl")

			runTarget("stream_partitioned_events_update.jsonl")

			partitionKeys() shouldContainExactly listOf("events\t", "events__tags\t")
			timestampColumnType() shouldBe "Nullable(Int64)"
			eventsContent() shouldContainExactly contentAfterUpdate
		}

		should("should keep using the partitioning of an existing table when the SCHEMA message has no partition_by") {
			runTarget("stream_partitioned_events.jsonl")
			val before = activeEventsParts()

			// Declares attributes.timestamp nullable and has no partition_by.
			runTarget("stream_unpartitioned_events_update.jsonl")

			partitionKeys() shouldContainExactly listOf("events\t$monthly", "events__tags\t")
			timestampColumnType() shouldBe "Int64"
			eventsContent() shouldContainExactly contentAfterUpdate
			listOf("202401", "202403", "202405").forEach { activeEventsParts()[it] shouldBe before[it] }
		}

		should("should refuse an existing root table partitioned by another key, without changing it") {
			runTarget("stream_partitioned_events_yearly.jsonl")
			fun tablesState() = partitionKeys() + eventsContent() +
					queryRows("SELECT table, name, type FROM system.columns WHERE database = '$db' ORDER BY table, name")

			val before = tablesState()

			shouldThrow<IllegalStateException> {
				runTarget("stream_partitioned_events_update.jsonl")
			}.message shouldContain "table events is partitioned by [toYear(toDateTime(attributes__timestamp, 'UTC'))] " +
					"but partition_by requires [toYYYYMM(toDateTime(`attributes__timestamp`, 'UTC'))]"

			tablesState() shouldContainExactly before
		}

		should("should explain a duplicate caused by a key moving to another partition") {
			runTarget("stream_partitioned_events.jsonl")

			shouldThrow<IllegalStateException> {
				runTarget("stream_partitioned_events_moved.jsonl")
			}.message shouldContain "Key [e1] of `events` is stored in 2 partitions"
		}
	}

	context("state_comment_key") {
		val key = "_singer_state"
		val config = writeConfig(baseConfig.copy(stateCommentKey = key))

		fun schema(stream: String, cleanFirst: Boolean = false) = mapOf(
			"type" to "SCHEMA",
			"stream" to stream,
			"schema" to mapOf(
				"type" to listOf("null", "object"),
				"properties" to mapOf(
					"id" to mapOf("type" to listOf("integer")),
					"tags" to mapOf(
						"type" to listOf("null", "array"),
						"items" to mapOf("type" to "object", "properties" to mapOf("name" to mapOf("type" to "string"))),
					),
				),
			),
			"key_properties" to listOf("id"),
			"clean_first" to cleanFirst,
		)

		fun record(stream: String, id: Int) =
			mapOf("type" to "RECORD", "stream" to stream, "record" to mapOf("id" to id, "tags" to listOf(mapOf("name" to "t$id"))))

		fun state(vararg bookmarks: Pair<String, Any?>, currentlySyncing: String? = null) =
			mapOf("type" to "STATE", "value" to mapOf("bookmarks" to mapOf(*bookmarks), "currently_syncing" to currentlySyncing))

		fun activeStreams(vararg streams: String) = mapOf("type" to "ACTIVE_STREAMS", "streams" to streams.toList())

		fun comment(table: String): String = jdbcTemplate.queryForObject<String>(
			"SELECT comment FROM system.tables WHERE database = '$db' AND name = '$table'",
		)

		fun stateComment(stream: String, bookmark: String, table: String = stream) =
			"""{"$key":{"stream":"$stream","table":"$table","bookmark":$bookmark}}"""

		should("keep each stream's bookmark in its root table's comment, and emit the rest of the state") {
			jdbcTemplate.execute("CREATE VIEW $db.a_view AS SELECT 1")

			val result = runTargetOn(
				listOf(
					schema("tickets"), record("tickets", 1), record("tickets", 2),
					state(
						"tickets" to mapOf("updated_at" to "2026-01-02T00:00:00Z"),
						"absent" to mapOf("x" to 1),
						"a_view" to 1,
						currentlySyncing = "tickets",
					),
				),
				config,
			)

			comment("tickets") shouldBe stateComment("tickets", """{"updated_at":"2026-01-02T00:00:00Z"}""")
			comment("tickets__tags") shouldBe ""
			result.stateFile.readLines() shouldBe listOf(
				"""{"bookmarks":{"absent":{"x":1},"a_view":1},"currently_syncing":"tickets"}""",
			)
			queryCount("tickets") shouldBe 2
		}

		should("keep the keys of the comment that hold no bookmark entry, and store any bookmark value as it is") {
			runTargetOn(listOf(schema("tickets"), state("tickets" to 1)), config)
			jdbcTemplate.execute(
				"""ALTER TABLE $db.tickets MODIFY COMMENT '{"other_key":{"stream":"tickets","bookmark":"x"},"$key":{"stream":"tickets","bookmark":1}}'""",
			)
			val bookmark = mapOf("cursor" to "it's a \\ \"quoted\" é\nvalue", "at" to listOf(1.5, null, true))

			val result = runTargetOn(listOf(schema("tickets"), state("tickets" to bookmark)), config)

			messageMapper.readValue(comment("tickets"), Map::class.java) shouldBe mapOf(
				"other_key" to mapOf("stream" to "tickets", "bookmark" to "x"),
				key to mapOf("stream" to "tickets", "table" to "tickets", "bookmark" to bookmark),
			)
			result.stateFile.readLines() shouldBe listOf("""{"bookmarks":{},"currently_syncing":null}""")
		}

		should("leave alone the comment of a stream outside the run, and drop its bookmark from the state when its table exists") {
			runTargetOn(listOf(schema("tickets"), state("tickets" to 1)), config)

			val result = runTargetOn(listOf(schema("orders"), state("tickets" to 2, "orders" to 3)), config)

			comment("tickets") shouldBe stateComment("tickets", "1")
			comment("orders") shouldBe stateComment("orders", "3")
			result.stateFile.readLines() shouldBe listOf("""{"bookmarks":{},"currently_syncing":null}""")
		}

		should("write the bookmark of a stream listed in ACTIVE_STREAMS that sent no SCHEMA in the run") {
			runTargetOn(listOf(schema("tickets"), state("tickets" to 1)), config)

			runTargetOn(listOf(activeStreams("tickets", "orders"), schema("orders"), state("tickets" to 2, "orders" to 3)), config)

			comment("tickets") shouldBe stateComment("tickets", "2")
			comment("orders") shouldBe stateComment("orders", "3")
		}

		should("keep a single bookmark entry in the comment of a stream of the run, the one of the last pipeline that synced it") {
			val otherKey = "_singer_state_other"
			val otherConfig = writeConfig(baseConfig.copy(stateCommentKey = otherKey))
			runTargetOn(listOf(schema("tickets"), schema("orders"), state("tickets" to 1, "orders" to 2)), config)

			runTargetOn(listOf(schema("orders"), state("orders" to 2)), otherConfig)
			comment("orders") shouldBe """{"$otherKey":{"stream":"orders","table":"orders","bookmark":2}}"""

			// A stale entry of another key next to the live one, as pipelines sharing a database left them before.
			jdbcTemplate.execute(
				"""ALTER TABLE $db.tickets MODIFY COMMENT '{"note":"x","$key":{"stream":"tickets","table":"tickets","bookmark":1},""" +
					""""$otherKey":{"stream":"tickets","table":"tickets","bookmark":0}}'""",
			)
			// The bookmark of tickets is unchanged: only the entry of the other key goes away.
			runTargetOn(listOf(schema("tickets"), state("tickets" to 1)), config)

			comment("tickets") shouldBe """{"note":"x","$key":{"stream":"tickets","table":"tickets","bookmark":1}}"""
			comment("orders") shouldBe """{"$otherKey":{"stream":"orders","table":"orders","bookmark":2}}"""
		}

		should("write an unchanged bookmark again into a table recreated by --update-streams or clean_first") {
			val messages = listOf(schema("tickets"), record("tickets", 1), state("tickets" to 1))
			runTargetOn(messages, config)

			runTargetOn(messages, config, updateStreams = listOf("tickets"))
			comment("tickets") shouldBe stateComment("tickets", "1")

			runTargetOn(listOf(schema("tickets", cleanFirst = true), record("tickets", 1), state("tickets" to 1)), config)
			comment("tickets") shouldBe stateComment("tickets", "1")
		}

		should("remove from its table's comment the bookmark the tap dropped from its state, for a stream of the run only") {
			runTargetOn(
				listOf(schema("tickets"), schema("orders"), schema("products"), state("tickets" to 1, "orders" to 2, "products" to 3)),
				config,
			)

			val result = runTargetOn(
				listOf(schema("tickets"), schema("orders"), state("tickets" to 1, "orders" to 2), state("tickets" to 1)),
				config,
			)

			comment("tickets") shouldBe stateComment("tickets", "1")
			comment("orders") shouldBe ""
			comment("products") shouldBe stateComment("products", "3")
			result.stateFile.readLines() shouldBe List(2) { """{"bookmarks":{},"currently_syncing":null}""" }
		}

		should("set aside the bookmark of a table renamed under another name") {
			runTargetOn(listOf(schema("tickets"), state("tickets" to 1)), config)
			jdbcTemplate.execute("RENAME TABLE $db.tickets TO $db.tickets_bak, $db.tickets__tags TO $db.tickets_bak__tags")

			// The orchestrator ignores the entry of tickets_bak, which names another table: the stream restarts from scratch.
			runTargetOn(listOf(schema("tickets"), state(), record("tickets", 1), state("tickets" to 2)), config)

			comment("tickets_bak") shouldBe stateComment("tickets", "1")
			comment("tickets") shouldBe stateComment("tickets", "2")
		}

		should("keep the bookmark of a stream whose SCHEMA comes after ACTIVE_STREAMS renamed its table as dropped") {
			runTargetOn(listOf(schema("tickets"), record("tickets", 1), state("tickets" to 1)), config)

			val result = runTargetOn(
				listOf(activeStreams(), state("tickets" to 1), schema("tickets"), record("tickets", 2), state("tickets" to 2)),
				config,
			)

			showTables() shouldContainExactlyInAnyOrder listOf("tickets", "tickets__tags")
			comment("tickets") shouldBe stateComment("tickets", "2")
			result.stateFile.readLines() shouldBe List(2) { """{"bookmarks":{},"currently_syncing":null}""" }
		}

		should("drop from the state the bookmark of a stream whose table ACTIVE_STREAMS renamed as dropped") {
			runTargetOn(
				listOf(schema("tickets"), schema("orders"), record("orders", 1), state("tickets" to 1, "orders" to 2)),
				config,
			)

			val result = runTargetOn(
				listOf(activeStreams("tickets"), schema("tickets"), state("tickets" to 3, "orders" to 2)),
				config,
			)

			result.stateFile.readLines() shouldBe listOf("""{"bookmarks":{},"currently_syncing":null}""")
			comment("tickets") shouldBe stateComment("tickets", "3")
			comment("_dropped_orders") shouldBe stateComment("orders", "2")
		}

		should("leave the state as it is when state_comment_key is not set") {
			val result = runTargetOn(listOf(schema("tickets"), state("tickets" to 1)))

			comment("tickets") shouldBe ""
			result.stateFile.readLines() shouldBe listOf("""{"bookmarks":{"tickets":1},"currently_syncing":null}""")
		}
	}
})

private data class TestTargetConfig(
	val host: String,
	val username: String,
	val password: String,
	val port: Int,
	val database: String,
	val extraActiveTables: List<String> = emptyList(),
	val batchSize: Int? = 100,
	val insertStreamTimeoutSec: Int? = 180,
	val translateValues: Boolean = false,
	val subtableSeparator: String? = null,
	val deletedRowsReclaimRatio: Double? = null,
	val stateCommentKey: String? = null,
)
