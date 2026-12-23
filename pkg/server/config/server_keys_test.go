package config

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/suite"
)

type ServerKeysSuite struct{ suite.Suite }

func TestServerKeysSuite(t *testing.T) { suite.Run(t, new(ServerKeysSuite)) }

// TestEverySettingIsRead: NewServerConfig copies the settings one by one, so a
// new field that it forgets is accepted in the file and then ignored.
func (s *ServerKeysSuite) TestEverySettingIsRead() {
	def, err := NewServerConfig(nil)
	s.Require().NoError(err)
	v := viper.New()
	want := map[string]any{}
	s.setAll(v, "server", reflect.ValueOf(*def), want)
	s.Require().Greater(len(want), 30)

	cfg, err := NewServerConfig(v)
	s.Require().NoError(err)
	got := map[string]any{}
	s.collect("server", reflect.ValueOf(*cfg), got)
	for key, val := range want {
		s.Equal(val, got[key], key)
	}
}

func key(prefix string, f reflect.StructField) string {
	name, _, _ := strings.Cut(f.Tag.Get("mapstructure"), ",")
	if name == "" {
		name = strings.ToLower(f.Name)
	}
	return prefix + "." + name
}

// setAll gives every scalar setting a value that is no default.
func (s *ServerKeysSuite) setAll(v *viper.Viper, prefix string, def reflect.Value, want map[string]any) {
	for f, fv := range def.Fields() {
		k := key(prefix, f)
		if f.Type.Kind() == reflect.Struct {
			s.setAll(v, k, fv, want)
			continue
		}
		val := reflect.New(f.Type).Elem()
		switch {
		case f.Type == reflect.TypeFor[time.Duration]():
			val.SetInt(int64(1234 * time.Second))
		case val.CanInt():
			val.SetInt(1234)
		case val.CanUint():
			val.SetUint(1234)
		case val.Kind() == reflect.String:
			val.SetString("x")
		case val.Kind() == reflect.Bool:
			val.SetBool(!fv.Bool())
		default:
			continue // lists
		}
		v.Set(k, val.Interface())
		want[k] = val.Interface()
	}
}

func (s *ServerKeysSuite) collect(prefix string, v reflect.Value, got map[string]any) {
	for f, fv := range v.Fields() {
		k := key(prefix, f)
		if f.Type.Kind() == reflect.Struct {
			s.collect(k, fv, got)
			continue
		}
		got[k] = fv.Interface()
	}
}
