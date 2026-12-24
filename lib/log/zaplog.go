// Copyright (c) 2022 DeBank Inc. <admin@debank.com>
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package log

import (
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var logger atomic.Pointer[zap.Logger]

func init() {
	InitLogger("info")
}

func currentLogger() *zap.Logger {
	if l := logger.Load(); l != nil {
		return l
	}
	InitLogger("info")
	return logger.Load()
}

func InitLogger(level string) {
	logLevel := zap.InfoLevel
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		logLevel = zap.DebugLevel
	case "info", "":
		logLevel = zap.InfoLevel
	case "warn", "warning":
		logLevel = zap.WarnLevel
	case "error":
		logLevel = zap.ErrorLevel
	default:
		// keep current level
	}
	ProductionModeWithoutStackTrace(logLevel)
}

func ProductionModeWithoutStackTrace(logLevel zapcore.Level) {
	config := zap.NewProductionConfig()
	config.Level = zap.NewAtomicLevelAt(logLevel)
	config.EncoderConfig.EncodeCaller = zapcore.ShortCallerEncoder
	config.DisableStacktrace = true

	buildLoggerWithConfig(config)
}

func buildLoggerWithConfig(config zap.Config) {
	zapLogger, err := config.Build(zap.AddCallerSkip(1))
	if err != nil {
		panic("init zap logger: " + err.Error())
	}
	logger.Store(zapLogger)
}

func Any(key string, value interface{}) zap.Field {
	return zap.Any(key, value)
}

// Info ...
func Info(msg string, fields ...zap.Field) {
	currentLogger().Info(msg, fields...)
}

// Warn ...
func Warn(msg string, fields ...zap.Field) {
	currentLogger().Warn(msg, fields...)
}

// Error ...
func Error(msg string, err error, fields ...zap.Field) {
	fields = append(fields, zap.Error(err))
	currentLogger().Error(msg, fields...)
}

// Debug  ...
func Debug(msg string, fields ...zap.Field) {
	currentLogger().Debug(msg, fields...)
}

// DebugEnabled reports whether debug logs are emitted. Hot paths should guard
// log.Debug calls with it so field construction is skipped entirely.
func DebugEnabled() bool {
	return currentLogger().Core().Enabled(zap.DebugLevel)
}

// Fatal ...
func Fatal(msg string, err error, fields ...zap.Field) {
	fields = append(fields, zap.Error(err))
	currentLogger().Fatal(msg, fields...)
}
