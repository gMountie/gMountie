// Swizzle: the brand's 404 state (org/brand design-system ui_kits/states,
// "Nothing at this address.") instead of Docusaurus's stock "contact the
// owner of the site" copy. Sleeping Pacer, a way back, and search.
// Styled via .not-found in custom.css §25.

import React from 'react';
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Heading from '@theme/Heading';

export default function NotFoundContent({className}) {
  return (
    <main className={clsx('container margin-vert--xl', className)}>
      <div className="not-found">
        <img
          className="not-found__pose"
          src={useBaseUrl('/img/mascot-sleeping.svg')}
          alt=""
          width="160"
          height="160"
        />
        <div>
          <p className="not-found__eyebrow">404 · not found</p>
          <Heading as="h1" className="not-found__title">
            Nothing at this address.
          </Heading>
          <p className="not-found__lede">
            The page may have moved, or it never existed. Search the docs
            with <kbd>Ctrl</kbd> <kbd>K</kbd>, or start from one of these.
          </p>
          <div className="not-found__actions">
            <Link className="button button--primary" to="/">
              Docs home
            </Link>
            <Link className="button button--secondary" to="/quickstart">
              Quickstart
            </Link>
            <Link
              className="button button--secondary"
              href="https://github.com/gMountie/gMountie/issues">
              Report a broken link
            </Link>
          </div>
        </div>
      </div>
    </main>
  );
}
