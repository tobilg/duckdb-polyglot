#include "polyglot_extension.hpp"

#include "polyglot_core.h"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/exception/parser_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parser_extension.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/set_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb {

static constexpr const char *INPUT_DIALECT_SETTING = "polyglot_input_dialect";
static constexpr const char *PARSER_OVERRIDE_SETTING = "allow_parser_override_extension";
static constexpr const char *TYPED_DIVISION_FUNCTION = "polyglot_typed_division";

//===--------------------------------------------------------------------===//
// Rust core
//===--------------------------------------------------------------------===//
static polyglot_str Ref(const string &value) {
	return {const_data_ptr_cast(value.data()), static_cast<size_t>(value.size())};
}

static polyglot_str Ref(const string_t &value) {
	return {const_data_ptr_cast(value.GetData()), static_cast<size_t>(value.GetSize())};
}

static void CollectString(void *context, const uint8_t *data, size_t len) {
	reinterpret_cast<vector<string> *>(context)->emplace_back(const_char_ptr_cast(data), len);
}

//! Calls into the Rust core; returns its results, or false with the error message as the only result
template <class FUNCTION, class... ARGS>
static bool TryCallCore(vector<string> &result, FUNCTION function, ARGS... args) {
	return function(args..., CollectString, &result) == 0;
}

template <class FUNCTION, class... ARGS>
static vector<string> CallCore(FUNCTION function, ARGS... args) {
	vector<string> result;
	if (!TryCallCore(result, function, args...)) {
		throw InvalidInputException(result.empty() ? "Unknown polyglot error" : result[0]);
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Scalar functions
//===--------------------------------------------------------------------===//
static void TranspileFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(),
	    [&](string_t sql, string_t from, string_t to) {
		    auto translated = CallCore(polyglot_core_transpile, Ref(sql), Ref(from), Ref(to));
		    return StringVector::AddString(result, translated[0]);
	    });
}

template <int32_t (*FUNCTION)(polyglot_str, polyglot_str, polyglot_emit_fn, void *)>
static void SqlDialectFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(args.data[0], args.data[1], result, args.size(),
	                                                      [&](string_t sql, string_t dialect) {
		                                                      auto output = CallCore(FUNCTION, Ref(sql), Ref(dialect));
		                                                      return StringVector::AddString(result, output[0]);
	                                                      });
}

static void ValidateFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat sql_data;
	UnifiedVectorFormat dialect_data;
	args.data[0].ToUnifiedFormat(count, sql_data);
	args.data[1].ToUnifiedFormat(count, dialect_data);
	auto sqls = UnifiedVectorFormat::GetData<string_t>(sql_data);
	auto dialects = UnifiedVectorFormat::GetData<string_t>(dialect_data);

	result.SetVectorType(VectorType::FLAT_VECTOR);
	for (idx_t i = 0; i < count; i++) {
		auto sql_idx = sql_data.sel->get_index(i);
		auto dialect_idx = dialect_data.sel->get_index(i);
		if (!sql_data.validity.RowIsValid(sql_idx) || !dialect_data.validity.RowIsValid(dialect_idx)) {
			result.SetValue(i, Value(result.GetType()));
			continue;
		}
		auto output = CallCore(polyglot_core_validate, Ref(sqls[sql_idx]), Ref(dialects[dialect_idx]));
		child_list_t<Value> fields;
		fields.emplace_back("valid", Value::BOOLEAN(output[0] == "1"));
		fields.emplace_back("message", Value(output[1]));
		fields.emplace_back("line", Value::INTEGER(NumericCast<int32_t>(std::stoll(output[2]))));
		fields.emplace_back("col", Value::INTEGER(NumericCast<int32_t>(std::stoll(output[3]))));
		result.SetValue(i, Value::STRUCT(std::move(fields)));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! polyglot_typed_division(a, b) stands for `a / b` in a dialect that divides integers as integers. It never
//! executes: once the operand types are known it is replaced by DuckDB's integer or fractional division.
static unique_ptr<Expression> BindTypedDivision(FunctionBindExpressionInput &input) {
	auto &children = input.children;
	bool integral = true;
	for (auto &child : children) {
		auto &type = child->GetReturnType();
		if (type.id() == LogicalTypeId::UNKNOWN) {
			// an untyped parameter: DuckDB binds again once its value (and with it the type) is known
			throw ParameterNotResolvedException();
		}
		integral = integral && type.IsIntegral();
	}
	FunctionBinder binder(input.context);
	return binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier(integral ? "//" : "/"),
	                                 std::move(children), true);
}

static void TypedDivisionFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	throw InternalException("polyglot_typed_division is resolved while binding and cannot be executed");
}

//===--------------------------------------------------------------------===//
// Table functions
//===--------------------------------------------------------------------===//
struct RowsBindData : public TableFunctionData {
	//! Row-major cells
	vector<string> cells;
	idx_t column_count = 1;
};

struct RowsGlobalState : public GlobalTableFunctionState {
	idx_t offset = 0;
};

static string StringArgument(TableFunctionBindInput &input, idx_t index) {
	auto &value = input.inputs[index];
	if (value.IsNull()) {
		throw InvalidInputException("Arguments must not be NULL");
	}
	return value.ToString();
}

static unique_ptr<FunctionData> RowsBind(vector<string> cells, std::initializer_list<const char *> columns,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<RowsBindData>();
	result->cells = std::move(cells);
	result->column_count = columns.size();
	for (auto &column : columns) {
		names.emplace_back(column);
		return_types.emplace_back(LogicalType::VARCHAR);
	}
	return std::move(result);
}

static unique_ptr<FunctionData> DialectsBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	return RowsBind(CallCore(polyglot_core_dialects), {"dialect_name"}, return_types, names);
}

static unique_ptr<FunctionData> LineageBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto sql = StringArgument(input, 0);
	auto dialect = StringArgument(input, 1);
	auto column = StringArgument(input, 2);
	return RowsBind(CallCore(polyglot_core_lineage, Ref(sql), Ref(dialect), Ref(column)),
	                {"node_name", "source_table"}, return_types, names);
}

static unique_ptr<FunctionData> DiffBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto source = StringArgument(input, 0);
	auto target = StringArgument(input, 1);
	auto dialect = StringArgument(input, 2);
	return RowsBind(CallCore(polyglot_core_diff, Ref(source), Ref(target), Ref(dialect)),
	                {"edit_type", "expression"}, return_types, names);
}

static unique_ptr<GlobalTableFunctionState> RowsInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<RowsGlobalState>();
}

static void RowsScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &bind_data = input.bind_data->Cast<RowsBindData>();
	auto &state = input.global_state->Cast<RowsGlobalState>();
	auto row_count = bind_data.cells.size() / bind_data.column_count;
	auto count = MinValue<idx_t>(row_count - state.offset, STANDARD_VECTOR_SIZE);
	for (idx_t i = 0; i < count; i++) {
		for (idx_t column = 0; column < output.ColumnCount(); column++) {
			output.data[column].Append(Value(bind_data.cells[(state.offset + i) * bind_data.column_count + column]));
		}
	}
	state.offset += count;
}

//===--------------------------------------------------------------------===//
// Native parsing
//===--------------------------------------------------------------------===//
//! Parses DuckDB SQL with DuckDB's own grammar. Parser overrides are disabled for this parse only, through the
//! options of this one parser, so translated SQL is never offered to the override again.
static vector<unique_ptr<SQLStatement>> ParseNative(const ParserOptions &options, const string &sql) {

	ParserOptions native_options = options;
	native_options.parser_override_setting = AllowParserOverride::DEFAULT_OVERRIDE;
	Parser parser(native_options);
	parser.ParseQuery(sql);
	return std::move(parser.statements);
}

//! The parser options of a connection, for code that is not handed them by DuckDB
static ParserOptions ConnectionParserOptions(ClientContext &context) {
	auto options = ParserOptions::Builtin();
	options.identifier_case_mode = Settings::Get<PreserveIdentifierCaseSetting>(context);
	options.integer_division = Settings::Get<IntegerDivisionSetting>(context);
	options.regex_match_operator_semantics = Settings::Get<RegexMatchOperatorSemanticsSetting>(context);
	options.max_expression_depth = Settings::Get<MaxExpressionDepthSetting>(context);
	options.extensions = DBConfig::GetConfig(context).GetCallbackManager();
	options.compiled_grammar = CompiledGrammar::Get(context);
	options.context = context;
	return options;
}

//! Translates SQL from a source dialect and parses the generated DuckDB SQL natively, exactly once
static vector<unique_ptr<SQLStatement>> TranslateAndParse(const ParserOptions &options, const string &sql,
                                                          const string &dialect, bool session) {
	vector<string> translated;
	if (!TryCallCore(translated, polyglot_core_translate, Ref(sql), Ref(dialect), session ? 1 : 0)) {
		throw ParserException("polyglot could not translate this %s statement to DuckDB SQL: %s", dialect,
		                      translated.empty() ? "unknown error" : translated[0]);
	}
	vector<unique_ptr<SQLStatement>> statements;
	for (auto &duckdb_sql : translated) {
		vector<unique_ptr<SQLStatement>> parsed;
		try {
			parsed = ParseNative(options, duckdb_sql);
		} catch (std::exception &ex) {
			// positions in the native error refer to the generated SQL, so show it
			ErrorData error(ex);
			throw ParserException("DuckDB rejected the SQL that polyglot generated from this %s statement: %s\n"
			                      "Generated SQL: %s",
			                      dialect, error.RawMessage(), duckdb_sql);
		}
		for (auto &statement : parsed) {
			statements.push_back(std::move(statement));
		}
	}
	return statements;
}

//===--------------------------------------------------------------------===//
// polyglot_query
//===--------------------------------------------------------------------===//
static unique_ptr<TableRef> PolyglotQueryBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	for (auto &value : input.inputs) {
		if (value.IsNull()) {
			throw BinderException("Cannot use NULL as function argument");
		}
	}
	auto sql = input.inputs[0].ToString();
	auto dialect = input.inputs[1].ToString();
	// The dialect is the explicit argument, never the session's input dialect, and the generated SQL goes
	// straight to the native grammar.
	auto statements = TranslateAndParse(ConnectionParserOptions(context), sql, dialect, false);
	if (statements.size() != 1 || statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw ParserException("polyglot_query expects a single SELECT statement");
	}
	auto &statement = statements[0];
	if (input.binder && input.binder->GetBindingMode() == BindingMode::PREPARE) {
		for (auto &entry : statement->named_param_map) {
			if (!input.binder->StatementHasParameter(entry.first)) {
				throw BinderException("Prepared statement parameter \"$%s\" only appears inside polyglot_query(): "
				                      "declare it in the outer statement as well",
				                      entry.first.GetIdentifierName());
			}
		}
	}
	return make_uniq<SubqueryRef>(unique_ptr_cast<SQLStatement, SelectStatement>(std::move(statement)));
}

//===--------------------------------------------------------------------===//
// Session dialect
//===--------------------------------------------------------------------===//
static bool IsNativeDialect(const string &dialect) {
	return dialect.empty() || dialect == "duckdb";
}

static string GetInputDialect(ClientContext &context) {
	Value value;
	if (!context.TryGetCurrentSetting(Identifier(INPUT_DIALECT_SETTING), value) || value.IsNull()) {
		return string();
	}
	return value.ToString();
}

static void SetInputDialect(ClientContext &context, SetScope scope, Value &parameter) {
	if (scope == SetScope::GLOBAL) {
		throw InvalidInputException("%s is a connection setting and cannot be set globally: use SET SESSION %s on "
		                            "each connection that should accept foreign SQL",
		                            INPUT_DIALECT_SETTING, INPUT_DIALECT_SETTING);
	}
	auto requested = parameter.IsNull() ? string() : parameter.ToString();
	StringUtil::Trim(requested);
	if (requested.empty()) {
		parameter = Value(string());
		return;
	}
	vector<string> name;
	if (!TryCallCore(name, polyglot_core_dialect_name, Ref(requested))) {
		throw InvalidInputException("Unknown SQL dialect '%s' for %s: see polyglot_dialects() for the supported names",
		                            requested, INPUT_DIALECT_SETTING);
	}
	if (!IsNativeDialect(name[0]) &&
	    Settings::Get<AllowParserOverrideExtensionSetting>(context) != AllowParserOverride::STRICT_OVERRIDE) {
		// Without the override DuckDB would keep parsing this connection's SQL natively, and 'fallback' would run
		// statements polyglot rejects as DuckDB SQL: both could silently give different answers.
		throw InvalidInputException("Cannot select input dialect '%s': this connection does not let parser extensions "
		                            "take over. Run SET SESSION %s = 'strict' on this connection first.",
		                            name[0], PARSER_OVERRIDE_SETTING);
	}
	parameter = Value(name[0]);
}

static bool IsSetting(const SQLStatement &statement, const char *setting) {
	if (statement.type != StatementType::SET_STATEMENT) {
		return false;
	}
	auto &set = statement.Cast<SetStatement>();
	return set.scope != SetScope::VARIABLE && StringUtil::CIEquals(set.name.GetIdentifierName(), setting);
}

//! Rejects statements that would leave a connection in a state where foreign SQL silently runs natively
static void CheckControlStatements(const vector<unique_ptr<SQLStatement>> &statements, const string &dialect) {
	for (auto &statement : statements) {
		if (IsSetting(*statement, INPUT_DIALECT_SETTING) && statements.size() > 1) {
			// the whole batch is parsed before its first statement runs, so a switch cannot apply to the rest
			throw InvalidInputException("%s cannot change in the middle of a batch: the dialect that is active when "
			                            "a batch is submitted applies to all of its statements. Submit SET/RESET %s "
			                            "on its own.",
			                            INPUT_DIALECT_SETTING, INPUT_DIALECT_SETTING);
		}
		if (IsNativeDialect(dialect) || !IsSetting(*statement, PARSER_OVERRIDE_SETTING)) {
			continue;
		}
		auto &set = statement->Cast<SetStatement>();
		bool stays_strict = false;
		if (set.set_type == SetType::SET) {
			auto &value = statement->Cast<SetVariableStatement>().value;
			// SET x = 'strict' and SET x = strict
			stays_strict = value && StringUtil::CIEquals(StringUtil::Replace(value->ToString(), "'", ""), "strict");
		}
		if (!stays_strict) {
			throw InvalidInputException("%s must stay 'strict' while input dialect '%s' is selected: run RESET %s "
			                            "first",
			                            PARSER_OVERRIDE_SETTING, dialect, INPUT_DIALECT_SETTING);
		}
	}
}

static bool OnlyControlStatements(const vector<unique_ptr<SQLStatement>> &statements) {
	for (auto &statement : statements) {
		if (!IsSetting(*statement, INPUT_DIALECT_SETTING) && !IsSetting(*statement, PARSER_OVERRIDE_SETTING)) {
			return false;
		}
	}
	return !statements.empty();
}

//! DuckDB offers every submission to this function once, as a whole, before parsing it natively. Errors are
//! thrown rather than returned so that they always reach the caller: a returned error lets DuckDB fall back to
//! running the original text as DuckDB SQL in some configurations.
static ParserOverrideResult PolyglotParserOverride(ParserExtensionInfo *info, const string &query,
                                                   ParserOptions &options) {
	if (!options.context) {
		return ParserOverrideResult();
	}
	auto dialect = GetInputDialect(*options.context);
	bool mentions_dialect = StringUtil::Contains(StringUtil::Lower(query), INPUT_DIALECT_SETTING);
	bool mentions_override = StringUtil::Contains(StringUtil::Lower(query), PARSER_OVERRIDE_SETTING);

	if (IsNativeDialect(dialect)) {
		if (!mentions_dialect) {
			return ParserOverrideResult();
		}
		// native SQL that may select a dialect: only inspect it, DuckDB reports its own syntax errors
		vector<unique_ptr<SQLStatement>> statements;
		try {
			statements = ParseNative(options, query);
		} catch (std::exception &) {
			return ParserOverrideResult();
		}
		CheckControlStatements(statements, dialect);
		return ParserOverrideResult(std::move(statements));
	}

	if (mentions_dialect || mentions_override) {
		// SET/RESET of the two settings that control this function are DuckDB statements in every dialect
		vector<unique_ptr<SQLStatement>> statements;
		try {
			statements = ParseNative(options, query);
		} catch (std::exception &) {
			statements.clear();
		}
		if (OnlyControlStatements(statements)) {
			CheckControlStatements(statements, dialect);
			return ParserOverrideResult(std::move(statements));
		}
	}

	auto statements = TranslateAndParse(options, query, dialect, true);
	CheckControlStatements(statements, dialect);
	return ParserOverrideResult(std::move(statements));
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//
static FunctionSignature SqlDialectSignature() {
	FunctionSignature signature;
	signature.AddParameter("sql", LogicalType::VARCHAR);
	signature.AddParameter("dialect", LogicalType::VARCHAR);
	return signature;
}

static void LoadInternal(ExtensionLoader &loader) {
	{
		auto signature = SqlDialectSignature();
		signature.AddParameter("to_dialect", LogicalType::VARCHAR, Value("duckdb"));
		signature.SetReturnType(LogicalType::VARCHAR);
		ScalarFunction function("polyglot_transpile", std::move(signature), TranspileFunction);
		function.SetFallible();
		loader.RegisterFunction(std::move(function));
	}
	{
		auto signature = SqlDialectSignature();
		signature.SetReturnType(LogicalType::STRUCT({{"valid", LogicalType::BOOLEAN},
		                                             {"message", LogicalType::VARCHAR},
		                                             {"line", LogicalType::INTEGER},
		                                             {"col", LogicalType::INTEGER}}));
		ScalarFunction function("polyglot_validate", std::move(signature), ValidateFunction);
		function.SetFallible();
		loader.RegisterFunction(std::move(function));
	}
	{
		auto signature = SqlDialectSignature();
		signature.SetReturnType(LogicalType::VARCHAR);
		ScalarFunction parse("polyglot_parse", signature, SqlDialectFunction<polyglot_core_parse>);
		parse.SetFallible();
		loader.RegisterFunction(std::move(parse));
		ScalarFunction optimize("polyglot_optimize", signature, SqlDialectFunction<polyglot_core_optimize>);
		optimize.SetFallible();
		loader.RegisterFunction(std::move(optimize));
	}
	{
		FunctionSignature signature;
		signature.AddParameter("dividend", LogicalType::ANY);
		signature.AddParameter("divisor", LogicalType::ANY);
		signature.SetReturnType(LogicalType::ANY);
		ScalarFunction function(TYPED_DIVISION_FUNCTION, std::move(signature), TypedDivisionFunction);
		function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		function.SetBindExpressionCallback(BindTypedDivision);
		loader.RegisterFunction(std::move(function));
	}

	loader.RegisterFunction(TableFunction("polyglot_dialects", FunctionSignature(), RowsScan, DialectsBind, RowsInit));
	{
		auto signature = SqlDialectSignature();
		signature.AddParameter("column_name", LogicalType::VARCHAR);
		loader.RegisterFunction(TableFunction("polyglot_lineage", std::move(signature), RowsScan, LineageBind, RowsInit));
	}
	{
		FunctionSignature signature;
		signature.AddParameter("source_sql", LogicalType::VARCHAR);
		signature.AddParameter("target_sql", LogicalType::VARCHAR);
		signature.AddParameter("dialect", LogicalType::VARCHAR);
		loader.RegisterFunction(TableFunction("polyglot_diff", std::move(signature), RowsScan, DiffBind, RowsInit));
	}
	{
		TableFunction function("polyglot_query", SqlDialectSignature(), nullptr, nullptr);
		function.bind_replace = PolyglotQueryBindReplace;
		loader.RegisterFunction(std::move(function));
	}

	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption(Identifier(INPUT_DIALECT_SETTING),
	                          "SQL dialect in which this connection submits statements; polyglot translates them "
	                          "to DuckDB SQL before they are parsed (empty: DuckDB SQL)",
	                          LogicalType::VARCHAR, Value(string()), SetInputDialect, SetScope::SESSION);

	ParserExtension parser_extension;
	parser_extension.parser_override = PolyglotParserOverride;
	ParserExtension::Register(config, std::move(parser_extension));
}

void PolyglotExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string PolyglotExtension::Name() {
	return "polyglot";
}

std::string PolyglotExtension::Version() const {
#ifdef EXT_VERSION_POLYGLOT
	return EXT_VERSION_POLYGLOT;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(polyglot, loader) {
	duckdb::LoadInternal(loader);
}
}
