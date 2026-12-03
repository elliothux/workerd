// Copyright (c) 2017-2022 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// Under the RUST_COMPAT_DATE autogate the compiler is Rust (`compat-date/`), and this file
// adapts its bridge to KJ types; otherwise it is the C++ one in compatibility-date-legacy.c++.

#include "compatibility-date.h"

#include <workerd/io/compat-date/bridge.rs.h>
#include <workerd/io/compatibility-date-legacy.h>
#include <workerd/io/maximum-compatibility-date.embed.h>
#include <workerd/util/autogate.h>

#include <kj-rs/convert.h>

#include <capnp/dynamic.h>
#include <capnp/message.h>
#include <capnp/schema.h>
#include <kj/debug.h>
#include <kj/map.h>
#include <kj/vector.h>

namespace workerd {

namespace ffi = rust::compat_date;

namespace {

kj::String jsonString(kj::StringPtr text) {
  static constexpr char HEX[] = "0123456789abcdef";
  kj::Vector<char> escaped(text.size() + 1);
  for (char c: text) {
    switch (c) {
      case '"':
        escaped.addAll("\\\""_kj);
        break;
      case '\\':
        escaped.addAll("\\\\"_kj);
        break;
      case '\b':
        escaped.addAll("\\b"_kj);
        break;
      case '\f':
        escaped.addAll("\\f"_kj);
        break;
      case '\n':
        escaped.addAll("\\n"_kj);
        break;
      case '\r':
        escaped.addAll("\\r"_kj);
        break;
      case '\t':
        escaped.addAll("\\t"_kj);
        break;
      default:
        if (static_cast<uint8_t>(c) < 0x20) {
          escaped.addAll("\\u00"_kj);
          auto byte = static_cast<uint8_t>(c);
          escaped.add(HEX[byte / 16]);
          escaped.add(HEX[byte % 16]);
        } else {
          escaped.add(c);
        }
    }
  }
  return kj::str('"', escaped.releaseAsArray(), '"');
}

void requireUniqueInputFlag(kj::HashSet<kj::String>& seen, kj::StringPtr flag) {
  KJ_REQUIRE(seen.find(flag) == kj::none, "duplicate compatibility input flag", flag);
  seen.insert(kj::str(flag));
}

::rust::Slice<const uint8_t> bytesOf(kj::StringPtr s) {
  return {reinterpret_cast<const uint8_t*>(s.begin()), s.size()};
}

// A list as the bridge takes one: a view of each string, which the list still owns.
template <typename T>
kj::Array<ffi::Bytes> bytesOfEach(const T& strings) {
  return KJ_MAP(s, strings) { return ffi::Bytes{bytesOf(s)}; };
}

ffi::DateValidation toFfi(CompatibilityDateValidation v) {
  switch (v) {
    case CompatibilityDateValidation::CODE_VERSION:
      return ffi::DateValidation::CodeVersion;
    case CompatibilityDateValidation::CURRENT_DATE_FOR_CLOUDFLARE:
      return ffi::DateValidation::CurrentDateForCloudflare;
    case CompatibilityDateValidation::FUTURE_FOR_TEST:
      return ffi::DateValidation::FutureForTest;
  }
  KJ_UNREACHABLE;
}

void compileFlags(kj::StringPtr compatDate,
    kj::ArrayPtr<const ffi::Bytes> flags,
    CompatibilityFlags::Builder output,
    ValidationErrorReporter& errorReporter,
    bool allowExperimentalFeatures,
    CompatibilityDateValidation dateValidation,
    kj::ArrayPtr<const kj::StringPtr> allowedExperimentalFlags,
    MainModuleIsPython mainModuleIsPython) {
  auto allowed = bytesOfEach(allowedExperimentalFlags);
  auto result = ffi::compile_compatibility_flags(bytesOf(compatDate), {flags.begin(), flags.size()},
      {allowed.begin(), allowed.size()},
      ffi::CompileOptions{
        .date_validation = toFfi(dateValidation),
        .allow_experimental = allowExperimentalFeatures,
        .main_module_is_python = mainModuleIsPython.toBool(),
      });

  auto fields = capnp::Schema::from<CompatibilityFlags>().getFields();
  KJ_ASSERT(result.enabled.size() == fields.size());
  auto dynamicOutput = capnp::toDynamic(output);
  for (auto i: kj::indices(fields)) {
    dynamicOutput.set(fields[i], result.enabled[i]);
  }

  for (auto& diagnostic: result.diagnostics) {
    auto message = kj::heapString(
        reinterpret_cast<const char*>(diagnostic.message.data()), diagnostic.message.size());
    if (diagnostic.kind == ffi::DiagnosticKind::Warning) {
      errorReporter.addWarning(kj::mv(message));
    } else {
      errorReporter.addError(kj::mv(message));
    }
  }
}

// The field's $compatEnableFlag, which lives in the schema, and so outlives every caller.
kj::StringPtr enableFlagName(capnp::StructSchema::Field field) {
  for (auto annotation: field.getProto().getAnnotations()) {
    if (annotation.getId() == COMPAT_ENABLE_FLAG_ANNOTATION_ID) {
      return annotation.getValue().getText();
    }
  }
  KJ_FAIL_ASSERT("decompiled a field without a $compatEnableFlag", field.getProto().getName());
}

kj::Array<kj::StringPtr> decompileFlags(CompatibilityFlags::Reader input, ffi::Decompile which) {
  auto canonical = capnp::canonicalize(input);
  auto bytes = canonical.asBytes();
  auto indices = ffi::decompile_compatibility_flags({bytes.begin(), bytes.size()}, which);
  auto fields = capnp::Schema::from<CompatibilityFlags>().getFields();
  auto names = kj::heapArrayBuilder<kj::StringPtr>(indices.size());
  for (auto index: indices) {
    names.add(enableFlagName(fields[index]));
  }
  return names.finish();
}

bool useRust() {
  return util::Autogate::isEnabled(util::AutogateKey::RUST_COMPAT_DATE);
}

}  // namespace

kj::String currentDateStr() {
  if (!useRust()) return compat_date_legacy::currentDateStr();
  return kj::str(ffi::current_date_str());
}

kj::String newestCompatDateStr() {
  if (!useRust()) return compat_date_legacy::newestCompatDateStr();
  return kj::str(ffi::newest_compat_date_str());
}

kj::String compatibilityCatalogJson() {
  auto schema = capnp::Schema::from<CompatibilityFlags>();
  kj::HashSet<kj::String> inputFlags;
  kj::Vector<kj::String> features;

  for (auto field: schema.getFields()) {
    kj::Maybe<kj::StringPtr> enableFlag;
    kj::Maybe<kj::StringPtr> disableFlag;
    kj::Maybe<kj::StringPtr> defaultOnDate;
    bool enabledForAllDates = false;
    bool experimental = false;
    bool pythonSnapshotRelease = false;
    kj::Vector<kj::String> implications;

    for (auto annotation: field.getProto().getAnnotations()) {
      if (annotation.getId() == COMPAT_ENABLE_FLAG_ANNOTATION_ID) {
        KJ_REQUIRE(enableFlag == kj::none, "duplicate enable flag annotation");
        enableFlag = annotation.getValue().getText();
      } else if (annotation.getId() == COMPAT_DISABLE_FLAG_ANNOTATION_ID) {
        KJ_REQUIRE(disableFlag == kj::none, "duplicate disable flag annotation");
        disableFlag = annotation.getValue().getText();
      } else if (annotation.getId() == COMPAT_ENABLE_DATE_ANNOTATION_ID) {
        KJ_REQUIRE(defaultOnDate == kj::none, "duplicate enable date annotation");
        defaultOnDate = annotation.getValue().getText();
      } else if (annotation.getId() == COMPAT_ENABLE_ALL_DATES_ANNOTATION_ID) {
        KJ_REQUIRE(!enabledForAllDates, "duplicate all-dates annotation");
        enabledForAllDates = true;
      } else if (annotation.getId() == EXPERIMENTAL_ANNOTATION_ID) {
        KJ_REQUIRE(!experimental, "duplicate experimental annotation");
        experimental = true;
      } else if (annotation.getId() == PYTHON_SNAPSHOT_RELEASE_ANNOTATION_ID) {
        KJ_REQUIRE(!pythonSnapshotRelease, "duplicate Python snapshot annotation");
        pythonSnapshotRelease = true;
      } else if (annotation.getId() == IMPLIED_BY_AFTER_DATE_ANNOTATION_ID) {
        auto implied = annotation.getValue().getStruct().as<ImpliedByAfterDate>();
        kj::Vector<kj::String> names;
        if (implied.hasName()) {
          names.add(jsonString(implied.getName()));
        } else {
          KJ_REQUIRE(implied.hasNames(), "invalid implied compatibility annotation");
          for (auto name: implied.getNames()) names.add(jsonString(name));
        }
        KJ_REQUIRE(!names.empty(), "empty implied compatibility annotation");
        implications.add(kj::str("{\"flags\":[", kj::strArray(names, ","),
            "],\"afterDate\":", jsonString(implied.getDate()), '}'));
      }
    }

    if (enableFlag == kj::none && disableFlag == kj::none) continue;
    kj::Vector<kj::String> members;
    members.add(kj::str("\"field\":", jsonString(field.getProto().getName())));
    KJ_IF_SOME(flag, enableFlag) {
      requireUniqueInputFlag(inputFlags, flag);
      members.add(kj::str("\"enableFlag\":", jsonString(flag)));
    }
    KJ_IF_SOME(flag, disableFlag) {
      requireUniqueInputFlag(inputFlags, flag);
      members.add(kj::str("\"disableFlag\":", jsonString(flag)));
    }
    KJ_IF_SOME(date, defaultOnDate) {
      members.add(kj::str("\"defaultOnDate\":", jsonString(date)));
    }
    members.add(kj::str("\"enabledForAllDates\":", enabledForAllDates ? "true" : "false"));
    members.add(kj::str("\"experimental\":", experimental ? "true" : "false"));
    members.add(kj::str("\"pythonSnapshotRelease\":", pythonSnapshotRelease ? "true" : "false"));
    if (!implications.empty()) {
      members.add(kj::str("\"impliedBy\":[", kj::strArray(implications, ","), ']'));
    }
    features.add(kj::str('{', kj::strArray(members, ","), '}'));
  }

  return kj::str("{\"schemaVersion\":1,\"validation\":\"code_version\",",
      "\"binaryMaximumDate\":", jsonString(MAXIMUM_COMPATIBILITY_DATE),
      ",\"futureDatesAllowed\":false,\"features\":[", kj::strArray(features, ","), "]}\n");
}

void compileCompatibilityFlags(kj::StringPtr compatDate,
    capnp::List<capnp::Text>::Reader compatFlags,
    CompatibilityFlags::Builder output,
    ValidationErrorReporter& errorReporter,
    bool allowExperimentalFeatures,
    CompatibilityDateValidation dateValidation,
    kj::ArrayPtr<const kj::StringPtr> allowedExperimentalFlags,
    MainModuleIsPython mainModuleIsPython) {
  if (!useRust()) {
    return compat_date_legacy::compileCompatibilityFlags(compatDate, compatFlags, output,
        errorReporter, allowExperimentalFeatures, dateValidation, allowedExperimentalFlags,
        mainModuleIsPython);
  }
  compileFlags(compatDate, bytesOfEach(compatFlags), output, errorReporter,
      allowExperimentalFeatures, dateValidation, allowedExperimentalFlags, mainModuleIsPython);
}

void compileCompatibilityFlags(kj::StringPtr compatDate,
    kj::ArrayPtr<const kj::String> compatFlags,
    CompatibilityFlags::Builder output,
    ValidationErrorReporter& errorReporter,
    bool allowExperimentalFeatures,
    CompatibilityDateValidation dateValidation,
    kj::ArrayPtr<const kj::StringPtr> allowedExperimentalFlags,
    MainModuleIsPython mainModuleIsPython) {
  if (!useRust()) {
    return compat_date_legacy::compileCompatibilityFlags(compatDate, compatFlags, output,
        errorReporter, allowExperimentalFeatures, dateValidation, allowedExperimentalFlags,
        mainModuleIsPython);
  }
  compileFlags(compatDate, bytesOfEach(compatFlags), output, errorReporter,
      allowExperimentalFeatures, dateValidation, allowedExperimentalFlags, mainModuleIsPython);
}

kj::Array<kj::StringPtr> decompileCompatibilityFlagsForFl(CompatibilityFlags::Reader input) {
  if (!useRust()) return compat_date_legacy::decompileCompatibilityFlagsForFl(input);
  return decompileFlags(input, ffi::Decompile::NeededByFl);
}

kj::Array<kj::StringPtr> decompileCompatibilityFlags(CompatibilityFlags::Reader input) {
  if (!useRust()) return compat_date_legacy::decompileCompatibilityFlags(input);
  return decompileFlags(input, ffi::Decompile::All);
}

kj::Maybe<kj::String> normalizeCompatDate(kj::StringPtr date) {
  if (!useRust()) return compat_date_legacy::normalizeCompatDate(date);
  auto normalized = ffi::normalize_compat_date(bytesOf(date));
  if (normalized.empty()) return kj::none;
  return kj::str(normalized);
}

}  // namespace workerd
