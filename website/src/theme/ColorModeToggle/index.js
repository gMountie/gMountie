// Swizzle: replace Docusaurus's icon color-mode toggle with the template's
// rectangular, labeled, two-state button ("Light" / "Dark"). Styled via
// .theme-toggle in custom.css §22.
//
// The label follows the *rendered* mode, not the stored choice: with
// respectPrefersColorScheme the choice (`value`) is null until the reader
// clicks, while the page may already be dark from the OS preference.

import React from 'react';
import clsx from 'clsx';
import {useColorMode} from '@docusaurus/theme-common';

export default function ColorModeToggle({className, onChange}) {
  const {colorMode} = useColorMode();
  const isDark = colorMode === 'dark';
  const next = isDark ? 'light' : 'dark';
  return (
    <button
      type="button"
      className={clsx('clean-btn', 'theme-toggle', className)}
      onClick={() => onChange(next)}
      title={`Switch to ${next} mode`}
      aria-label={`Switch to ${next} mode`}>
      {isDark ? 'Dark' : 'Light'}
    </button>
  );
}
