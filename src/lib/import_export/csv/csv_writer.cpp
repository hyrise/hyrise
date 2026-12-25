#include "csv_writer.hpp"

#include <cstddef>
#include <fstream>
#include <iomanip>
#include <string>
#include <vector>

#include <boost/variant/get.hpp>

#include "nlohmann/json.hpp"

#include "all_type_variant.hpp"
#include "import_export/csv/csv_meta.hpp"
#include "storage/table.hpp"
#include "types.hpp"
#include "utils/assert.hpp"

namespace hyrise {

void CsvWriter::write(const Table& table, const std::string& filename, const CsvParseConfig& config) {
  _generate_meta_info_file(table, filename + CsvMeta::META_FILE_EXTENSION, config);
  _generate_content_file(table, filename, config);
}

void CsvWriter::_generate_meta_info_file(const Table& table, const std::string& filename,
                                         const CsvParseConfig& config) {
  auto meta = CsvMeta{};
  meta.config = config;

  // Column Types
  const auto column_count = table.column_count();
  for (auto column_id = ColumnID{0}; column_id < column_count; ++column_id) {
    auto column_meta = ColumnMeta{};
    column_meta.name = table.column_name(column_id);
    column_meta.type = data_type_to_string.left.at(table.column_data_type(column_id));
    column_meta.nullable = table.column_is_nullable(column_id);

    meta.columns.push_back(column_meta);
  }

  const auto meta_json = nlohmann::json(meta);
  auto meta_file_stream = std::ofstream{filename};
  meta_file_stream << std::setw(4) << meta_json << "\n";
}

void CsvWriter::_generate_content_file(const Table& table, const std::string& filename, const CsvParseConfig& config) {
  /**
   * A naively exported csv file is a materialized file in row format.
   * This offers some advantages, but also disadvantages.
   * The advantages are that it is very straight forward to implement for any segment type
   * as it does not care about representation of values. Also, probably, the main reason for this,
   * it makes is very easy to load this data into a different database.
   * The disadvantage is that it can be quite slow if the data has been compressed before.
   * Also, it does not involve the column-oriented style used in Hyrise.
   */

  // Open file for writing
  auto ofstream = std::ofstream{};
  ofstream.exceptions(std::ifstream::failbit | std::ifstream::badbit);
  ofstream.open(filename);

  /**
   * Multiple rows containing the values of each respective row are written.
   * Therefore we first iterate through the chunks, then through the rows
   * in the chunks and afterwards through the segments of the chunks.
   *
   * This is a lot of iterating, but to convert a column-based table to
   * a row-based representation takes some effort.
   */
  const auto chunk_count = table.chunk_count();
  const auto column_count = table.column_count();
  for (auto chunk_id = ChunkID{0}; chunk_id < chunk_count; ++chunk_id) {
    const auto chunk = table.get_chunk(chunk_id);
    Assert(chunk, "Physically deleted chunk should not reach this point, see get_chunk / #1686.");

    const auto chunk_size = chunk->size();
    for (auto chunk_offset = ChunkOffset{0}; chunk_offset < chunk_size; ++chunk_offset) {
      for (auto column_id = ColumnID{0}; column_id < column_count; ++column_id) {
        const auto segment = chunk->get_segment(column_id);

        // The previous implementation did a double dispatch (at least two virtual method calls)
        // So the subscript operator cannot be much slower.
        const auto value = (*segment)[chunk_offset];
        if (column_id != ColumnID{0}) {
          ofstream << config.separator;
        }
        _write(value, ofstream, config);
      }

      ofstream << config.delimiter;
    }
  }

  ofstream.close();
}

void CsvWriter::_write(const AllTypeVariant& value, std::ofstream& ofstream, const CsvParseConfig& config) {
  if (variant_is_null(value)) {
    if (config.null_handling == NullHandling::NullStringAsNull && !config.empty_field_as_null) {
      ofstream << config.null_string;
    }
    return;
  }

  if (value.type() == typeid(pmr_string)) {
    _write_string_value(boost::get<pmr_string>(value), ofstream, config);
    return;
  }

  ofstream << value;
}

void CsvWriter::_write_string_value(const pmr_string& value, std::ofstream& ofstream, const CsvParseConfig& config) {
  /**
   * We put the quotechars around any string value by default
   * as this is the only time when a comma (,) might be inside a value.
   * This might consume more space, however it speeds the program as it
   * does not require additional checks.
   * If we start allowing more characters as delimiter, we should change
   * this behaviour to either general quoting or checking for "illegal"
   * characters.
   */
  ofstream << config.quote;
  ofstream << _escape(value, config);
  ofstream << config.quote;
}

/*
 * Escapes each quote character with an escape symbol.
 */
pmr_string CsvWriter::_escape(const pmr_string& string, const CsvParseConfig& config) {
  auto result = pmr_string{string};
  auto next_pos = size_t{0};
  while (std::string::npos != (next_pos = result.find(config.quote, next_pos))) {
    result.insert(next_pos, 1, config.escape);
    // Has to jump 2 positions ahead because a new character had been inserted.
    next_pos += 2;
  }
  return result;
}

}  // namespace hyrise
